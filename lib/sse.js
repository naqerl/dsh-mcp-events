/**
 * Server-sent events parsing for Streamable HTTP responses.
 *
 * The transport layer delivers every `data:` payload as one JSON-RPC message.
 * Framing follows the SSE grammar: blank line terminates an event, `data:`
 * lines are joined with newlines, and comment lines are ignored.
 */

import { abortError } from './util.js'

/**
 * Yield raw SSE data payloads from a fetch response body.
 * @param {ReadableStream<Uint8Array>} body - response body.
 * @param {AbortSignal} [signal] - cancels the read.
 */
export async function* sseEvents(body, signal) {
  if (!body) throw new Error('response has no body')
  const reader = body.getReader()
  const decoder = new TextDecoder()
  let buffer = ''
  let data = []

  const onAbort = () => {
    reader.cancel(abortError()).catch(() => {})
  }
  signal?.addEventListener('abort', onAbort, { once: true })

  try {
    for (;;) {
      if (signal?.aborted) throw abortError()
      const { done, value } = await reader.read()
      if (done) break
      buffer += decoder.decode(value, { stream: true })
      let index
      while ((index = buffer.indexOf('\n')) >= 0) {
        let line = buffer.slice(0, index)
        buffer = buffer.slice(index + 1)
        if (line.endsWith('\r')) line = line.slice(0, -1)
        if (line === '') {
          if (data.length > 0) {
            yield data.join('\n')
            data = []
          }
          continue
        }
        if (line.startsWith(':')) continue
        const colon = line.indexOf(':')
        const field = colon === -1 ? line : line.slice(0, colon)
        let valueText = colon === -1 ? '' : line.slice(colon + 1)
        if (valueText.startsWith(' ')) valueText = valueText.slice(1)
        if (field === 'data') data.push(valueText)
      }
    }
    if (data.length > 0) yield data.join('\n')
  } finally {
    signal?.removeEventListener('abort', onAbort)
  }
}
