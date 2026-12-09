/**
 * Configuration normalization for the MCP events plugin.
 *
 * The profile row supplies ordinary JSON. Every value is defensive so an
 * incomplete row leaves a usable plugin instead of a failed activation.
 */

import { readFileSync } from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { clamp } from './util.js'

/** Default webhook path on the Harness web server. */
export const DEFAULT_WEBHOOK_PATH = '/mcp-events/webhook'

/** Resolve the plugin configuration; throws only for unusable server rows. */
export function resolveConfig(raw) {
  const input = raw !== null && typeof raw === 'object' ? raw : {}
  const home = process.env.DSH_HOME || path.join(os.homedir(), '.dsh')

  const delivery = input.delivery !== null && typeof input.delivery === 'object' ? input.delivery : {}
  const nudges = input.nudges !== null && typeof input.nudges === 'object' ? input.nudges : {}
  const webhook = input.webhook !== null && typeof input.webhook === 'object' ? input.webhook : {}
  const storage = input.storage !== null && typeof input.storage === 'object' ? input.storage : {}

  const servers = []
  const seen = new Set()
  for (const [index, row] of (Array.isArray(input.servers) ? input.servers : []).entries()) {
    const server = normalizeServer(row, index)
    if (seen.has(server.id)) throw new Error(`Duplicate MCP server id "${server.id}" in the plugin config`)
    seen.add(server.id)
    servers.push(server)
  }

  const webhookPath = typeof webhook.path === 'string' && webhook.path.startsWith('/') ? webhook.path : DEFAULT_WEBHOOK_PATH

  return {
    servers,
    delivery: {
      mode: ['auto', 'poll', 'push', 'webhook'].includes(delivery.mode) ? delivery.mode : 'auto',
      pollFloorMs: clamp(Number(delivery.pollFloorMs) || 1000, 100, 60_000),
      pollMaxIntervalMs: clamp(Number(delivery.pollMaxIntervalMs) || 60_000, 1000, 3_600_000),
      batchWindowMs: clamp(Number(delivery.batchWindowMs) || 1200, 0, 60_000),
      streamHeartbeatFactor: clamp(Number(delivery.streamHeartbeatFactor) || 3, 2, 10),
      maxAgeMs: clamp(Number(delivery.maxAgeMs) || 86_400_000, 1, 30 * 86_400_000),
    },
    nudges: {
      maxEventsPerMessage: clamp(Number(nudges.maxEventsPerMessage) || 20, 1, 200),
      maxCharsPerEvent: clamp(Number(nudges.maxCharsPerEvent) || 800, 80, 20_000),
      maxCharsPerMessage: clamp(Number(nudges.maxCharsPerMessage) || 8000, 500, 100_000),
      maxOutboxAgeMs: clamp(Number(nudges.maxOutboxAgeMs) || 86_400_000, 60_000, 30 * 86_400_000),
      retryDelayMs: 2000,
    },
    webhook: {
      enabled: webhook.enabled !== false,
      path: webhookPath,
      publicUrl: typeof webhook.publicUrl === 'string' ? webhook.publicUrl.trim().replace(/\/+$/, '') : '',
      maxSkewSeconds: clamp(Number(webhook.maxSkewSeconds) || 300, 30, 3600),
    },
    requestTimeoutMs: clamp(Number(input.requestTimeoutMs) || 30_000, 1000, 600_000),
    storageFile: typeof storage.file === 'string' && storage.file.trim() !== ''
      ? storage.file
      : path.join(home, 'mcp-events', 'state.json'),
  }
}

function normalizeServer(row, index) {
  if (row === null || typeof row !== 'object') throw new Error(`MCP server row ${index} must be an object`)
  const id = typeof row.id === 'string' && row.id.trim() !== '' ? row.id.trim() : `server-${index + 1}`
  const transport = row.transport ?? (row.url ? 'streamable-http' : row.command ? 'stdio' : undefined)
  if (transport === 'streamable-http') {
    if (typeof row.url !== 'string' || row.url === '') throw new Error(`MCP server "${id}" needs a url`)
    return {
      id,
      transport,
      url: row.url,
      headers: withBearer(normalizeHeaders(row.headers), row, id),
      enabled: row.enabled !== false,
    }
  }
  if (transport === 'stdio') {
    if (typeof row.command !== 'string' || row.command === '') throw new Error(`MCP server "${id}" needs a command`)
    return {
      id,
      transport,
      command: row.command,
      args: Array.isArray(row.args) ? row.args.map(String) : [],
      env: normalizeEnv(row.env),
      cwd: typeof row.cwd === 'string' ? row.cwd : undefined,
      enabled: row.enabled !== false,
    }
  }
  throw new Error(`MCP server "${id}" needs transport "streamable-http" (url) or "stdio" (command)`)
}

/** Attach a bearer credential from inline config or a token file to the headers. */
function withBearer(headers, row, id) {
  if (headers.Authorization !== undefined) return headers
  let token = typeof row.bearerToken === 'string' && row.bearerToken !== '' ? row.bearerToken : undefined
  const file = typeof row.tokenFile === 'string' && row.tokenFile !== ''
    ? row.tokenFile
    : typeof row.bearerTokenFile === 'string' && row.bearerTokenFile !== '' ? row.bearerTokenFile : undefined
  if (token === undefined && file !== undefined) {
    try {
      token = readFileSync(file, 'utf8').trim()
    } catch (error) {
      throw new Error(`MCP server "${id}": cannot read token file ${JSON.stringify(file)}: ${String(error)}`)
    }
  }
  if (token === undefined || token === '') return headers
  return { ...headers, Authorization: `Bearer ${token}` }
}

function normalizeHeaders(headers) {
  const out = {}
  if (headers !== null && typeof headers === 'object') {
    for (const [key, value] of Object.entries(headers)) out[key] = String(value)
  }
  return out
}

function normalizeEnv(env) {
  const out = {}
  if (env !== null && typeof env === 'object') {
    for (const [key, value] of Object.entries(env)) out[key] = String(value)
  }
  return out
}

/** Find one configured server row. */
export function findServer(config, id) {
  const server = config.servers.find(row => row.id === id)
  if (server === undefined) {
    throw new Error(`Unknown MCP server "${id}" (configured: ${config.servers.map(row => row.id).join(', ') || 'none'})`)
  }
  return server
}
