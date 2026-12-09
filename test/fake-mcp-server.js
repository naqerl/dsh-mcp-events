/**
 * Fake MCP server used by test/e2e.mjs.
 *
 * Implements the events extension surface the plugin needs: initialize,
 * server/discover, events/list, events/poll, events/subscribe (push SSE and
 * webhook delivery), events/unsubscribe, and the legacy events/stream alias.
 */

import http from 'node:http'
import { createHmac } from 'node:crypto'

function json(res, value, status = 200) {
  res.statusCode = status
  res.setHeader('content-type', 'application/json')
  res.end(JSON.stringify(value))
}

function bases(now = Date.now()) {
  return {
    poll: '/mcp',
    eventDefinitions: [
      {
        name: 'tick',
        description: 'Periodic ticks for tests',
        delivery: { modes: ['poll', 'push', 'webhook'], heartbeatMs: 400 },
      },
      {
        name: 'webhook-only',
        description: 'Only webhook delivery is offered',
        delivery: { modes: ['webhook'] },
      },
    ],
  }
}

async function readBody(req) {
  const chunks = []
  for await (const chunk of req) chunks.push(chunk)
  return Buffer.concat(chunks).toString('utf8')
}

export async function startFakeServer() {
  const counters = new Map()
  const webhooks = []
  const server = http.createServer(async (req, res) => {
    if (req.method !== 'POST' || !String(req.url).startsWith('/mcp')) {
      res.statusCode = 404
      res.end('not found')
      return
    }
    let message
    try {
      message = JSON.parse(await readBody(req))
    } catch {
      return json(res, { error: 'bad json' }, 400)
    }
    const { id, method, params = {} } = message ?? {}
    if (method === 'notifications/initialized') {
      res.statusCode = 202
      res.end()
      return
    }
    if (method === 'initialize') {
      return json(res, {
        jsonrpc: '2.0',
        id,
        result: {
          protocolVersion: '2026-07-28',
          capabilities: { extensions: { 'io.modelcontextprotocol/events': {} } },
          serverInfo: { name: 'fake-events', version: '1.0.0' },
        },
      })
    }
    if (method === 'server/discover') {
      return json(res, {
        jsonrpc: '2.0',
        id,
        result: {
          serverInfo: { name: 'fake-events', version: '1.0.0' },
          capabilities: { extensions: { 'io.modelcontextprotocol/events': {} } },
          supportedVersions: ['2026-07-28'],
        },
      })
    }
    if (method === 'events/list') {
      return json(res, { jsonrpc: '2.0', id, result: { events: bases().eventDefinitions } })
    }
    if (method === 'events/poll') {
      const name = params.name
      const count = (counters.get(name) ?? 0) + 1
      counters.set(name, count)
      const event = {
        eventId: `${name}-${count}`,
        name,
        timestamp: new Date().toISOString(),
        data: { message: `poll ${count} for ${name}`, n: count },
        cursor: `cursor-${count}`,
      }
      return json(res, {
        jsonrpc: '2.0',
        id,
        result: { events: [event], cursor: `cursor-${count}`, nextPollMs: 80, hasMore: false },
      })
    }
    if (method === 'events/unsubscribe') {
      return json(res, { jsonrpc: '2.0', id, result: {} })
    }
    if (method === 'events/subscribe' && params?.delivery?.mode === 'webhook') {
      const target = {
        id: `wh-${webhooks.length + 1}`,
        name: params.name,
        url: params.delivery.url,
        secret: params.delivery.secret,
        createdAt: Date.now(),
      }
      webhooks.push(target)
      const ttlSeconds = 60
      json(res, {
        jsonrpc: '2.0',
        id,
        result: { id: target.id, ttlSeconds, refreshBefore: new Date(Date.now() + ttlSeconds * 1000).toISOString(), cursor: 'cursor-wh-1' },
      })
      setTimeout(() => { void sendWebhook(target, 1) }, 120)
      return
    }
    if (method === 'events/subscribe' || method === 'events/stream') {
      return openPushStream(req, res, method, id, params)
    }
    return json(res, {
      jsonrpc: '2.0',
      id,
      error: { code: -32601, message: `Method not found: ${String(method)}` },
    })
  })

  function openPushStream(req, res, method, id, params) {
    res.writeHead(200, {
      'content-type': 'text/event-stream',
      'cache-control': 'no-store',
      connection: 'keep-alive',
    })
    const subscriptionId = `${method}-${id}`
    const notification = (m, p) => res.write(`data: ${JSON.stringify({ jsonrpc: '2.0', method: m, params: p })}\n\n`)
    notification('notifications/events/active', {
      subscriptionId,
      cursor: params.cursor ?? `cursor-${method}-0`,
      heartbeatMs: 400,
    })
    let count = 0
    const events = setInterval(() => {
      count += 1
      notification('notifications/events/event', {
        eventId: `push-${count}`,
        name: params.name,
        timestamp: new Date().toISOString(),
        data: { message: `push ${count}`, n: count },
        cursor: `push-cursor-${count}`,
      })
    }, 120)
    const heartbeat = setInterval(() => {
      notification('notifications/events/heartbeat', { cursor: `push-cursor-${count}` })
    }, 400)
    const stop = () => {
      clearInterval(events)
      clearInterval(heartbeat)
      res.end()
    }
    req.on('close', stop)
    req.on('end', () => {})
    res.on('error', stop)
  }

  async function sendWebhook(target, n) {
    const body = JSON.stringify({
      cursor: `wh-cursor-${n}`,
      event: {
        eventId: `webhook-${n}`,
        name: target.name,
        timestamp: new Date().toISOString(),
        data: { message: `webhook ${n}`, n },
      },
    })
    const timestamp = String(Math.floor(Date.now() / 1000))
    const secret = Buffer.from(target.secret.replace(/^whsec_/, ''), 'base64')
    const signature = createHmac('sha256', secret).update(`${`msg_${n}`}.${timestamp}.${body}`).digest('base64')
    const response = await fetch(target.url, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'webhook-id': `msg_${n}`,
        'webhook-timestamp': timestamp,
        'webhook-signature': `v1,${signature}`,
      },
      body,
    })
    if (!response.ok) {
      console.error(`fake server: webhook delivery failed with ${response.status}`)
    }
  }

  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  const address = server.address()
  return {
    url: `http://127.0.0.1:${address.port}/mcp`,
    webhooks,
    close: () => new Promise((resolve) => server.close(resolve)),
  }
}
