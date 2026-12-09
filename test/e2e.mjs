/**
 * End-to-end test for the plugin without a harness: a fake MCP server, a fake
 * agent registry, a real HTTP receiver for webhook delivery, and the plugin's
 * Runtime/Notifier/Store directly.
 *
 *   node test/e2e.mjs
 */

import http from 'node:http'
import os from 'node:os'
import path from 'node:path'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { createHmac } from 'node:crypto'
import { startFakeServer } from './fake-mcp-server.js'
import { resolveConfig } from '../lib/config.js'
import { Store } from '../lib/store.js'
import { Notifier } from '../lib/nudge.js'
import { Runtime } from '../lib/runtime.js'
import { verifyWebhook } from '../lib/webhook.js'

const SESSION = 'session-test'

let failures = 0
function check(name, condition, detail) {
  if (condition) {
    console.log(`ok   ${name}`)
    return
  }
  failures += 1
  console.log(`FAIL ${name}${detail === undefined ? '' : `: ${detail}`}`)
}

async function waitFor(predicate, timeoutMs = 5000, label = 'condition') {
  const start = Date.now()
  while (Date.now() - start < timeoutMs) {
    const value = predicate()
    if (value) return value
    await new Promise(resolve => setTimeout(resolve, 25))
  }
  throw new Error(`timed out waiting for ${label}`)
}

async function controlCall(method, path, body) {
  const req = {
    method,
    url: path,
    headers: {},
    async *[Symbol.asyncIterator]() {
      if (body !== undefined) yield Buffer.from(JSON.stringify(body))
    },
  }
  let status = 0
  let payload = ''
  const res = {
    setHeader() {},
    end(chunk) {
      status = res.statusCode
      payload = chunk === undefined ? '' : String(chunk)
    },
  }
  await runtime.handleControlRequest(req, res)
  return { status, body: payload === '' ? null : JSON.parse(payload) }
}

const dir = await mkdtemp(path.join(os.tmpdir(), 'mcp-events-e2e-'))
const fake = await startFakeServer()
const received = []
const agent = {
  session: { id: SESSION },
  followup(message) { received.push(message) },
}
const agents = new Map([[SESSION, agent]])
const toolDefinitions = []
const logger = { debug() {}, info() {}, warn() {}, error() {} }

let runtime
const receiver = http.createServer((req, res) => runtime.handleWebhookRequest(req, res))
await new Promise(resolve => receiver.listen(0, '127.0.0.1', resolve))
const receiverOrigin = `http://127.0.0.1:${receiver.address().port}`

const ctx = {
  logger,
  get(name) {
    if (name === 'agents') return agents
    if (name === 'sessions') return { flush: async () => true }
    if (name === 'webServer') return { register: () => () => {}, getOrigin: () => receiverOrigin }
    return undefined
  },
  effect(fn) {
    const dispose = fn?.()
    return typeof dispose === 'function' ? dispose : () => {}
  },
  inject(_services, callback) { callback(this) },
  tools: { register(definition) { toolDefinitions.push(definition); return () => {} } },
}

const config = resolveConfig({
  servers: [{ id: 'fake', url: fake.url }],
  delivery: { mode: 'auto', pollFloorMs: 50, pollMaxIntervalMs: 500, batchWindowMs: 50 },
  webhook: { enabled: true, publicUrl: receiverOrigin },
  storage: { file: path.join(dir, 'state.json') },
})
const store = new Store({ file: config.storageFile, logger })
const notifier = new Notifier({ ctx, store, config, logger })
runtime = new Runtime({ ctx, store, config, notifier, logger })
runtime.mountWebhook()
await runtime.start()

try {
  // ── discovery and tool registration ───────────────────────────────────────
  const servers = await runtime.describeServers()
  check('configured server is listed', servers.length === 1 && servers[0].id === 'fake')
  const probe = await runtime.probeServer('fake')
  check('server connects and advertises the events extension', probe.connected === true && probe.eventsExtension === true)
  check('events/list returns the fake events', probe.eventNames?.includes('tick') === true)

  const tools = await import('../lib/tools.js')
  tools.registerTools(ctx, runtime)
  check('eight tools are registered', toolDefinitions.length === 8)
  const subscribeTool = toolDefinitions.find(definition => definition.name === 'mcp_events_subscribe')
  check('subscribe tool carries a plain JSON schema', subscribeTool.parameters.type === 'object')
  check('subscribe tool declares an output renderer', typeof subscribeTool.output.render === 'function')

  // ── poll delivery ─────────────────────────────────────────────────────────
  const pollSub = await runtime.subscribe({ serverId: 'fake', event: 'tick', mode: 'poll', sessionId: SESSION })
  check('poll subscription persisted in connecting state', pollSub.subscription.mode === 'poll')
  await waitFor(() => received.some(message => message.content[0].text.includes('poll 1')), 5000, 'poll nudge')
  const pollNudge = received.find(message => message.content[0].text.includes('poll 1'))
  check('poll nudge is a user-role message', pollNudge.role === 'user' && Array.isArray(pollNudge.content))
  check('poll nudge names the subscription', pollNudge.content[0].text.includes(pollSub.subscription.id))
  check('poll nudge uses the external-event source', pollNudge.source?.kind === 'webhook')

  // ── push delivery ─────────────────────────────────────────────────────────
  const pushSub = await runtime.subscribe({ serverId: 'fake', event: 'tick', mode: 'push', sessionId: SESSION })
  await waitFor(() => received.some(message => message.content[0].text.includes('push 1')), 5000, 'push nudge')
  const pushState = runtime.list().find(item => item.id === pushSub.subscription.id)
  check('push subscription is active', pushState.status === 'active', JSON.stringify(pushState))

  // ── webhook delivery ──────────────────────────────────────────────────────
  const webhookSub = await runtime.subscribe({ serverId: 'fake', event: 'tick', mode: 'webhook', sessionId: SESSION })
  await waitFor(() => fake.webhooks.length === 1, 5000, 'webhook registration')
  const registration = fake.webhooks[0]
  check('webhook registration points at the harness route', registration.url.startsWith(`${receiverOrigin}/mcp-events/webhook`))
  check('webhook registration carries a secret', registration.secret.startsWith('whsec_'))
  await waitFor(() => received.some(message => message.content[0].text.includes('webhook 1')), 5000, 'webhook nudge')
  const webhookState = runtime.list().find(item => item.id === webhookSub.subscription.id)
  check('webhook registration TTL is tracked', typeof webhookState.refreshBefore === 'string')

  // ── history and persistence ───────────────────────────────────────────────
  const history = runtime.history(pollSub.subscription.id, 10)
  check('history keeps event payloads', history.events.length > 0 && history.events[0].data !== null)
  const persisted = JSON.parse(await readFile(config.storageFile, 'utf8'))
  check('three subscriptions are persisted', Object.keys(persisted.subscriptions).length === 3)
  check('webhook secret is persisted', typeof Object.values(persisted.subscriptions).find(item => item.mode === 'webhook').webhookSecret === 'string')

  // ── chat controls ─────────────────────────────────────────────────────────
  const control = runtime.controlState(SESSION)
  check('control state lists this chat subscriptions', control.enabled === true && control.subscriptions.length === 3)
  check('control state carries recent payloads', Array.isArray(control.subscriptions[0].recent) && control.subscriptions[0].recent.length > 0)
  const beforeCount = runtime.controlState(SESSION).subscriptions[0].receivedCount
  await store.setSessionEnabled(SESSION, false)
  check('disabling the chat turns delivery off', runtime.controlState(SESSION).enabled === false)
  await new Promise(resolve => setTimeout(resolve, 900))
  check('no outbox items accrue while the chat is off', store.outbox().length === 0)
  await store.setSessionEnabled(SESSION, true)
  check('re-enabling the chat restores delivery', runtime.controlState(SESSION).enabled === true)

  // ── pause / resume ────────────────────────────────────────────────────────
  const paused = await runtime.update(pollSub.subscription.id, { enabled: false })
  check('pause disables the subscription', paused.enabled === false)
  await runtime.update(pollSub.subscription.id, { enabled: true })
  const resumed = runtime.list().find(item => item.id === pollSub.subscription.id)
  check('resume re-enables the subscription', resumed.enabled === true)

  // ── webhook signature verification ────────────────────────────────────────
  const secretBytes = Buffer.from('test-secret-bytes')
  const secret = `whsec_${secretBytes.toString('base64')}`
  const body = JSON.stringify({ hello: 'world' })
  const timestamp = String(Math.floor(Date.now() / 1000))
  const sign = id => createHmac('sha256', secretBytes).update(`${id}.${timestamp}.${body}`).digest('base64')
  const headers = id => ({
    'webhook-id': id,
    'webhook-timestamp': timestamp,
    'webhook-signature': `v1,${sign(id)}`,
  })
  check('valid signature accepted', verifyWebhook({ secret, headers: headers('msg-1'), rawBody: body }).ok === true)
  check('tampered body rejected', verifyWebhook({ secret, headers: headers('msg-1'), rawBody: `${body}x` }).ok === false)
  const stale = { ...headers('msg-2'), 'webhook-timestamp': String(Math.floor(Date.now() / 1000) - 1000) }
  check('stale timestamp rejected', verifyWebhook({ secret, headers: stale, rawBody: body }).ok === false)

  // ── control routes ────────────────────────────────────────────────────────
  const stateRoute = await controlCall('GET', `/mcp-events/api/state?sessionId=${SESSION}`)
  check('state route answers this chat', stateRoute.status === 200 && stateRoute.body.subscriptions.length === 3)
  const batchRoute = await controlCall('POST', '/mcp-events/api/subscriptions', { ids: [pollSub.subscription.id, pushSub.subscription.id], enabled: false, sessionId: SESSION })
  check('batch toggle route updates both', batchRoute.status === 200 && batchRoute.body.updated === 2)
  const controlAfterBatch = runtime.controlState(SESSION)
  check('disabled-for-this-chat subscriptions report off', controlAfterBatch.subscriptions.filter(item => item.status === 'off').length === 2)
  check('other chats list every subscription while off', (await controlCall('GET', '/mcp-events/api/state?sessionId=other-chat')).body.subscriptions.every(item => item.enabled === false))
  const enableOther = await controlCall('POST', '/mcp-events/api/subscriptions', { ids: [pushSub.subscription.id], enabled: true, sessionId: 'other-chat' })
  check('enabling in another chat targets that chat', enableOther.body.updated === 1 && runtime.list().find(item => item.id === pushSub.subscription.id).targets.includes('other-chat'))
  check('other chat now sees the group enabled', (await controlCall('GET', '/mcp-events/api/state?sessionId=other-chat')).body.subscriptions.find(item => item.id === pushSub.subscription.id).enabled === true)

  // ── unsubscribe ───────────────────────────────────────────────────────────
  const removeRoute = await controlCall('POST', '/mcp-events/api/unsubscribe', { ids: [pollSub.subscription.id] })
  check('unsubscribe route removes the subscription', removeRoute.status === 200 && removeRoute.body.removed === 1)
  check('unsubscribe removes the subscription', runtime.list().every(item => item.id !== pollSub.subscription.id))
} finally {
  await runtime.stop()
  await new Promise(resolve => receiver.close(resolve))
  await fake.close()
  await rm(dir, { recursive: true, force: true })
}

console.log(failures === 0 ? '\nall checks passed' : `\n${failures} check(s) failed`)
process.exit(failures === 0 ? 0 : 1)
