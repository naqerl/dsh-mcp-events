/**
 * Minimal MCP transports: Streamable HTTP and stdio.
 *
 * Both expose the same shape used by `McpClient`: `start`, `stop`, `request`,
 * `openStream`, `notify`. The HTTP transport treats a long-lived SSE response
 * as the stream; stdio routes notifications by method.
 */

import { spawn } from 'node:child_process'
import { sseEvents } from './sse.js'
import { PROTOCOL_VERSION, abortError } from './util.js'

/** Turn a JSON-RPC error object into a thrown Error with `code` and `data`. */
export function rpcError(error) {
  const failure = new Error(error?.message ?? 'MCP request failed')
  failure.name = 'McpError'
  failure.code = error?.code
  failure.data = error?.data
  return failure
}

function parseEnvelope(payload) {
  try {
    const parsed = JSON.parse(payload)
    return parsed !== null && typeof parsed === 'object' ? parsed : undefined
  } catch {
    return undefined
  }
}

async function drain(res) {
  try {
    await res.body?.cancel?.()
  } catch {
    // The response is already consumed or closed.
  }
}

async function describeBody(res) {
  try {
    const text = await res.text()
    return text === '' ? '' : `: ${text.slice(0, 300)}`
  } catch {
    return ''
  }
}

/** Streamable HTTP transport: one endpoint, JSON or SSE responses. */
export class HttpTransport {
  constructor({ url, headers, logger, fetchImpl }) {
    this.url = url
    this.baseHeaders = headers ?? {}
    this.logger = logger
    this.fetch = fetchImpl ?? globalThis.fetch
    this.sessionId = null
    this.protocolVersion = PROTOCOL_VERSION
  }

  headers() {
    return {
      'content-type': 'application/json',
      accept: 'application/json, text/event-stream',
      'mcp-protocol-version': this.protocolVersion,
      ...(this.sessionId === null ? {} : { 'mcp-session-id': this.sessionId }),
      ...this.baseHeaders,
    }
  }

  async start() {
    if (typeof this.fetch !== 'function') throw new Error('This runtime has no fetch implementation')
  }

  async post(message, { signal } = {}) {
    const res = await this.fetch(this.url, {
      method: 'POST',
      headers: this.headers(),
      body: JSON.stringify(message),
      signal,
    })
    const sessionId = res.headers.get('mcp-session-id')
    if (sessionId !== null && sessionId !== '') this.sessionId = sessionId
    return res
  }

  async request(message, { signal, timeoutMs = 30_000, onNotification } = {}) {
    const controller = new AbortController()
    const onOuterAbort = () => controller.abort(signal?.reason)
    signal?.addEventListener('abort', onOuterAbort, { once: true })
    let timer
    if (Number.isFinite(timeoutMs) && timeoutMs > 0) {
      timer = setTimeout(() => controller.abort(new Error('MCP request timed out')), timeoutMs)
      timer.unref?.()
    }
    try {
      const res = await this.post(message, { signal: controller.signal })
      if (!res.ok) {
        const text = await res.text().catch(() => '')
        const envelope = parseEnvelope(text)
        if (envelope?.error !== undefined) throw rpcError(envelope.error)
        throw new Error(`HTTP ${res.status} ${res.statusText}${text === '' ? '' : `: ${text.slice(0, 300)}`}`)
      }
      const contentType = res.headers.get('content-type') ?? ''
      if (contentType.includes('text/event-stream')) {
        for await (const payload of sseEvents(res.body, controller.signal)) {
          const envelope = parseEnvelope(payload)
          if (envelope === undefined) continue
          if (envelope.id === message.id) {
            if (envelope.error !== undefined) throw rpcError(envelope.error)
            return envelope
          }
          if (envelope.method !== undefined) onNotification?.(envelope)
        }
        throw new Error('MCP server closed the stream before answering')
      }
      const body = await res.json()
      const envelopes = Array.isArray(body) ? body : [body]
      for (const envelope of envelopes) {
        if (envelope?.id === message.id) {
          if (envelope.error !== undefined) throw rpcError(envelope.error)
          return envelope
        }
      }
      for (const envelope of envelopes) if (envelope?.method !== undefined) onNotification?.(envelope)
      throw new Error('MCP server returned no answer for the request')
    } finally {
      if (timer !== undefined) clearTimeout(timer)
      signal?.removeEventListener('abort', onOuterAbort)
    }
  }

  async openStream(message, { signal, onNotification } = {}) {
    const res = await this.post(message, { signal })
    if (!res.ok) {
      const raw = await res.text().catch(() => '')
      let envelope
      try {
        const parsed = raw === '' ? undefined : JSON.parse(raw)
        envelope = Array.isArray(parsed) ? parsed.find(entry => entry?.id === message.id) ?? parsed[0] : parsed
      } catch {
        envelope = undefined
      }
      if (envelope?.error !== undefined) throw rpcError(envelope.error)
      throw new Error(`HTTP ${res.status} ${res.statusText}${raw === '' ? '' : `: ${raw.slice(0, 300)}`}`)
    }
    const contentType = res.headers.get('content-type') ?? ''
    if (!contentType.includes('text/event-stream')) {
      const body = await res.json()
      const envelope = Array.isArray(body) ? body.find(entry => entry?.id === message.id) : body
      if (envelope?.error !== undefined) throw rpcError(envelope.error)
      return envelope
    }
    // The stream may deliver the JSON-RPC result frame first and then keep
    // pushing notifications (ntfy-style servers do exactly this). Keep the
    // result and keep reading until the stream ends or is aborted.
    let response = null
    for await (const payload of sseEvents(res.body, signal)) {
      const envelope = parseEnvelope(payload)
      if (envelope === undefined) continue
      if (envelope.id !== undefined && envelope.id === message.id) {
        if (envelope.error !== undefined) throw rpcError(envelope.error)
        response = envelope
        continue
      }
      if (envelope.method !== undefined) onNotification?.(envelope)
    }
    return response
  }

  notify(message) {
    this.post(message).then(res => drain(res), error => {
      this.logger.warn(`mcp-events: notification ${message.method} failed: ${String(error)}`)
    })
  }

  async stop() {
    this.sessionId = null
  }
}

/** stdio transport: newline-delimited JSON-RPC over a child process. */
export class StdioTransport {
  constructor({ command, args, env, cwd, logger }) {
    this.command = command
    this.args = args ?? []
    this.env = env ?? {}
    this.cwd = cwd
    this.logger = logger
    this.process = null
    this.buffer = ''
    this.pending = new Map()
    this.streamListeners = new Set()
    this.closed = false
    this.protocolVersion = PROTOCOL_VERSION
  }

  async start() {
    if (this.process !== null) return
    this.process = spawn(this.command, this.args, {
      cwd: this.cwd,
      env: { ...process.env, ...this.env },
      stdio: ['pipe', 'pipe', 'pipe'],
    })
    this.closed = false
    this.process.stdout.setEncoding('utf8')
    this.process.stdout.on('data', chunk => this.onData(chunk))
    this.process.stderr.setEncoding('utf8')
    this.process.stderr.on('data', chunk => {
      const text = String(chunk).trim()
      if (text !== '') this.logger.info?.(`mcp-events: ${this.command} stderr: ${text.slice(0, 500)}`)
    })
    this.process.on('exit', (code, signal) => {
      this.closed = true
      const error = new Error(`MCP stdio process exited (code ${code}, signal ${signal ?? 'none'})`)
      for (const entry of this.pending.values()) entry.reject(error)
      this.pending.clear()
    })
    this.process.stdin.on('error', error => {
      this.logger.warn(`mcp-events: stdin error: ${String(error)}`)
    })
    await new Promise((resolve, reject) => {
      this.process.once('spawn', resolve)
      this.process.once('error', reject)
    })
  }

  onData(chunk) {
    this.buffer += chunk
    let index
    while ((index = this.buffer.indexOf('\n')) >= 0) {
      const line = this.buffer.slice(0, index).trim()
      this.buffer = this.buffer.slice(index + 1)
      if (line === '') continue
      const envelope = parseEnvelope(line)
      if (envelope === undefined) continue
      this.handle(envelope)
    }
  }

  handle(envelope) {
    if (envelope.id !== undefined && this.pending.has(envelope.id)) {
      const entry = this.pending.get(envelope.id)
      this.pending.delete(envelope.id)
      entry.resolve(envelope)
      return
    }
    if (envelope.method !== undefined) {
      for (const listener of this.streamListeners) listener(envelope)
    }
  }

  send(message) {
    if (this.closed || this.process === null) throw new Error('MCP stdio transport is not running')
    this.process.stdin.write(`${JSON.stringify(message)}\n`)
  }

  async request(message, { signal, timeoutMs = 30_000, onNotification, streaming = false } = {}) {
    if (this.closed || this.process === null) throw new Error('MCP stdio transport is not running')
    if (signal?.aborted) throw abortError()
    return new Promise((resolve, reject) => {
      let timer
      const cleanup = () => {
        if (timer !== undefined) clearTimeout(timer)
        signal?.removeEventListener('abort', onAbort)
        this.pending.delete(message.id)
        if (streaming) this.streamListeners.delete(listener)
      }
      const onAbort = () => {
        cleanup()
        reject(abortError())
      }
      const listener = envelope => {
        if (envelope.method !== undefined) onNotification?.(envelope)
      }
      if (streaming) this.streamListeners.add(listener)
      this.pending.set(message.id, {
        resolve: envelope => {
          cleanup()
          if (envelope.error !== undefined) reject(rpcError(envelope.error))
          else resolve(envelope)
        },
        reject: error => {
          cleanup()
          reject(error)
        },
      })
      signal?.addEventListener('abort', onAbort, { once: true })
      if (Number.isFinite(timeoutMs) && timeoutMs > 0) {
        timer = setTimeout(() => {
          cleanup()
          reject(new Error(`MCP request ${message.method} timed out`))
        }, timeoutMs)
        timer.unref?.()
      }
      try {
        this.send(message)
      } catch (error) {
        cleanup()
        reject(error)
      }
    })
  }

  async openStream(message, { signal, onNotification } = {}) {
    return this.request(message, { signal, onNotification, streaming: true, timeoutMs: 0 })
  }

  notify(message) {
    try {
      this.send(message)
    } catch (error) {
      this.logger.warn(`mcp-events: notification ${message.method} failed: ${String(error)}`)
    }
  }

  async stop() {
    this.closed = true
    this.streamListeners.clear()
    if (this.process !== null) {
      this.process.kill('SIGTERM')
      const child = this.process
      const killer = setTimeout(() => {
        if (child.exitCode === null) child.kill('SIGKILL')
      }, 3000)
      killer.unref?.()
      this.process = null
    }
    for (const entry of this.pending.values()) entry.reject(new Error('MCP transport stopped'))
    this.pending.clear()
  }
}
