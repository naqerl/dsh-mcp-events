/**
 * Standard Webhooks signature verification.
 * https://www.standardwebhooks.com/
 *
 * A sender signs `<id>.<timestamp>.<raw body>` with HMAC-SHA256 keyed by the
 * base64-decoded secret (the `whsec_` prefix is not part of the key), and
 * puts `v1,<base64 signature>` into `webhook-signature`. Several signatures
 * may be space-separated; any match wins. The timestamp is Unix seconds and
 * must be close to now to bound replay.
 */

import { createHmac, timingSafeEqual } from 'node:crypto'

function decodeSecret(secret) {
  const body = String(secret ?? '').startsWith('whsec_') ? String(secret).slice('whsec_'.length) : String(secret ?? '')
  const padded = body + '='.repeat((4 - (body.length % 4)) % 4)
  const decoded = Buffer.from(padded, 'base64')
  if (decoded.length === 0) throw new Error('webhook secret is empty')
  return decoded
}

function headerValue(headers, name) {
  if (headers === undefined || headers === null) return undefined
  const direct = headers[name]
  if (typeof direct === 'string') return direct
  const lowered = name.toLowerCase()
  for (const [key, value] of Object.entries(headers)) {
    if (key.toLowerCase() !== lowered) continue
    return Array.isArray(value) ? value[0] : typeof value === 'string' ? value : undefined
  }
  return undefined
}

/**
 * @returns {{ ok: true } | { ok: false, reason: string }}
 */
export function verifyWebhook({ secret, headers, rawBody, maxSkewSeconds = 300, now = Date.now() }) {
  const id = headerValue(headers, 'webhook-id')
  const timestamp = headerValue(headers, 'webhook-timestamp')
  const signatureHeader = headerValue(headers, 'webhook-signature')
  if (id === undefined || id === '') return { ok: false, reason: 'missing webhook-id header' }
  if (timestamp === undefined || timestamp === '') return { ok: false, reason: 'missing webhook-timestamp header' }
  if (signatureHeader === undefined || signatureHeader === '') return { ok: false, reason: 'missing webhook-signature header' }

  const seconds = Number(timestamp)
  if (!Number.isFinite(seconds)) return { ok: false, reason: 'webhook-timestamp is not a Unix timestamp' }
  const skew = Math.abs(now / 1000 - seconds)
  if (skew > maxSkewSeconds) return { ok: false, reason: `webhook-timestamp is ${Math.round(skew)}s away from now` }

  let key
  try {
    key = decodeSecret(secret)
  } catch (error) {
    return { ok: false, reason: String(error instanceof Error ? error.message : error) }
  }

  const body = Buffer.isBuffer(rawBody) ? rawBody : Buffer.from(String(rawBody ?? ''), 'utf8')
  const expected = createHmac('sha256', key).update(`${id}.${timestamp}.`).update(body).digest()

  for (const candidate of String(signatureHeader).split(/\s+/)) {
    const [version, value] = candidate.split(',', 2)
    if (version !== 'v1' || value === undefined || value === '') continue
    const padded = value + '='.repeat((4 - (value.length % 4)) % 4)
    let received
    try {
      received = Buffer.from(padded, 'base64')
    } catch {
      continue
    }
    if (received.length === expected.length && timingSafeEqual(received, expected)) return { ok: true }
  }
  return { ok: false, reason: 'no matching v1 signature' }
}
