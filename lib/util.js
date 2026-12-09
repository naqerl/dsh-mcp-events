/**
 * Shared helpers for the MCP events plugin.
 */

import { randomUUID } from 'node:crypto'

/** Protocol revision this client speaks; the events extension is defined for 2026-07-28 and later. */
export const PROTOCOL_VERSION = '2026-07-28'

/** Older protocol revisions the client can fall back to when a server refuses the latest. */
export const KNOWN_VERSIONS = ['2026-07-28', '2025-11-25', '2025-06-18']

/** Extension identifier registered in server/client capabilities. */
export const EVENTS_EXTENSION = 'io.modelcontextprotocol/events'

/** Client identity sent in `initialize`. */
export const CLIENT_INFO = Object.freeze({ name: 'dsh-mcp-events', title: 'DSH MCP events', version: '0.1.0' })

/** Build an abort error that survives `instanceof`-free checks by name. */
export function abortError(reason) {
  const error = new Error(reason ?? 'aborted')
  error.name = 'AbortError'
  return error
}

/** Whether a thrown value is an abort. */
export function isAbort(error) {
  return error?.name === 'AbortError'
}

/** Current time as an ISO-8601 string. */
export function nowIso() {
  return new Date().toISOString()
}

/** Random identifier with a readable prefix. */
export function newId(prefix) {
  return `${prefix}-${randomUUID()}`
}

/** Add +/- factor spread to one delay, for reconnect loops. */
export function jitter(ms, factor = 0.2) {
  const spread = ms * factor
  return Math.max(0, Math.round(ms - spread + Math.random() * spread * 2))
}

/** Sleep that rejects with an abort error when the signal fires. */
export function sleep(ms, signal) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(abortError())
      return
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort)
      resolve()
    }, Math.max(0, ms))
    const onAbort = () => {
      clearTimeout(timer)
      signal?.removeEventListener('abort', onAbort)
      reject(abortError())
    }
    signal?.addEventListener('abort', onAbort, { once: true })
  })
}

/** Clamp a number into a closed range. */
export function clamp(value, min, max) {
  if (!Number.isFinite(value)) return min
  return Math.min(max, Math.max(min, value))
}

/** Truncate a string on a character budget, appending an ellipsis when cut. */
export function clip(text, max) {
  const value = String(text ?? '')
  if (!Number.isFinite(max) || max <= 0) return value
  return value.length > max ? `${value.slice(0, Math.max(0, max - 1))}…` : value
}

/** JSON-stringify a value defensively, clipped to a character budget. */
export function stringify(value, max = 2000) {
  try {
    return clip(JSON.stringify(value), max)
  } catch {
    return clip(String(value), max)
  }
}

/** Deep-clone a JSON value. */
export function clone(value) {
  return value === undefined ? undefined : JSON.parse(JSON.stringify(value))
}

/** Pick the delivery mode for one event, in `auto` preference order. */
export function chooseDeliveryMode(delivery, requested, webhookAvailable) {
  const declared = Array.isArray(delivery) ? delivery : Array.isArray(delivery?.modes) ? delivery.modes : []
  const modes = declared.filter(mode => typeof mode === 'string')
  if (requested !== undefined && requested !== null && requested !== 'auto') {
    if (!modes.includes(requested)) {
      throw new Error(`Event does not support "${requested}" delivery (available: ${modes.join(', ') || 'none'})`)
    }
    if (requested === 'webhook' && !webhookAvailable) {
      throw new Error('Webhook delivery needs the web server route and a reachable public URL; set webhook.publicUrl in the plugin config first')
    }
    return requested
  }
  if (modes.includes('push')) return 'push'
  if (modes.includes('poll')) return 'poll'
  if (modes.includes('webhook')) {
    if (!webhookAvailable) {
      throw new Error('Event only supports webhook delivery, but the webhook receiver is unavailable; set webhook.publicUrl in the plugin config')
    }
    return 'webhook'
  }
  throw new Error(`Event offers no supported delivery mode (available: ${modes.join(', ') || 'none'})`)
}

/** Redact credential-like values from a headers object for display. */
export function redactHeaders(headers) {
  const out = {}
  for (const [key, value] of Object.entries(headers ?? {})) {
    out[key] = /authorization|token|key|secret|cookie/i.test(key) ? '***' : value
  }
  return out
}
