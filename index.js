/**
 * dsh-mcp-events — persistent MCP event subscriptions for DeepSeek Harness.
 *
 * Implements the consumer side of the MCP events extension (SEP-3415):
 *   events/list, events/poll, events/subscribe (push stream or webhook delivery),
 *   events/unsubscribe, plus the `notifications/events/*` stream notifications.
 *
 * The plugin keeps a durable subscription list, maintains each subscription's
 * connection (poll loop, long-lived stream, or TTL-refreshed webhook
 * registration), and nudges the target agent with `agent.followup` so queued
 * events turn into agent turns.
 */

import { resolveConfig } from './lib/config.js'
import { Notifier } from './lib/nudge.js'
import { Runtime } from './lib/runtime.js'
import { Store } from './lib/store.js'
import { registerTools } from './lib/tools.js'

export const name = 'mcp-events'
export const inject = ['tools', 'sessions']

function loggerOf(ctx) {
  const logger = ctx.logger
  if (logger !== undefined && typeof logger.info === 'function') return logger
  return {
    debug() {},
    info: (...args) => console.info('[mcp-events]', ...args),
    warn: (...args) => console.warn('[mcp-events]', ...args),
    error: (...args) => console.error('[mcp-events]', ...args),
  }
}

export function apply(ctx, config = {}) {
  const settings = resolveConfig(config)
  const logger = loggerOf(ctx)
  const store = new Store({ file: settings.storageFile, logger })
  const notifier = new Notifier({ ctx, store, config: settings, logger })
  const runtime = new Runtime({ ctx, store, config: settings, notifier, logger })

  ctx.effect(
    () => () => {
      runtime.stop().catch((error) => logger.warn(`mcp-events: shutdown failed: ${String(error)}`))
    },
    'mcp-events: runtime',
  )

  const disposers = registerTools(ctx, runtime)
  ctx.effect(
    () => () => {
      for (const dispose of disposers) {
        try { dispose() } catch {}
      }
    },
    'mcp-events: tools',
  )

  runtime.mountWebhook()

  return runtime.start().catch((error) => {
    logger.error(`mcp-events: failed to start: ${error instanceof Error ? error.message : String(error)}`)
    throw error
  })
}
