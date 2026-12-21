import { addAbortListener } from 'node:events'
import { setImmediate } from 'node:timers/promises'
import {
  BridgeError, decodeColumns, decodeEmpty, decodeMultiGet, decodePage, decodePoint, decodeTicket, decodeTotal,
  encodeMultiGet, encodePatch, encodeRows, minimum, streamRequest, u64
} from './codec.mjs'
import { Transport } from './transport.mjs'

export { BridgeError }
export const version = '1.1.0'

// Explicit iterator return is deterministic. If a caller loses a suspended
// iterator, its token cannot cancel any later cursor on this transport.
const abandoned = new FinalizationRegistry(({ transport, token }) => {
  transport.call('cancel', u64(token), decodeEmpty).catch(() => {})
})

export class Client {
  #transport
  #mutable
  #closing = false

  constructor(transport) {
    if (!(transport instanceof Transport)) throw new BridgeError('InvalidSchema')
    this.#transport = transport
    this.#mutable = transport.capabilities.profile === 'mutable'
  }

  static async open(path, options) {
    return new Client(await Transport.open(path, options))
  }

  get capabilities() {
    return this.#transport.capabilities
  }

  async close() {
    this.#closing = true
    await this.#transport.close()
  }

  async [Symbol.asyncDispose]() {
    await this.close()
  }

  #require(operation) {
    if (this.#closing) throw new BridgeError('Io')
    if (!this.#transport.capabilities.operations.includes(operation)) {
      throw new BridgeError('Unsupported')
    }
  }

  async insert(rows) {
    this.#require('insert')
    return this.#transport.call('insert', encodeRows(rows, this.#mutable), decodeTicket)
  }

  async sync() {
    this.#require('sync')
    return this.#transport.call('sync', undefined, data => decodeTicket(data, 0n))
  }

  async barrier(ticket, { signal } = {}) {
    this.#require('barrier')
    const payload = u64(ticket)
    const decode = data => decodeTicket(data, ticket > 0n ? ticket : 1n)
    if (signal === undefined) return this.#transport.call('barrier', payload, decode)
    if (!(signal instanceof AbortSignal)) throw new BridgeError('InvalidSchema')
    signal.throwIfAborted()

    // Only the wait is cancellable. The transport must consume even a late error.
    const cancelled = Promise.withResolvers()
    const listener = addAbortListener(signal, () => cancelled.reject(signal.reason))
    try {
      const progress = this.#transport.call('barrier', payload, decode)
      return await Promise.race([progress, cancelled.promise])
    } finally {
      listener[Symbol.dispose]()
    }
  }

  async get(id) {
    return this.#transport.call('get', u64(id), data => decodePoint(data, this.#mutable, id))
  }

  async multiGet(ids) {
    this.#require('multi_get')
    const request = encodeMultiGet(ids)
    return this.#transport.call('multi_get', request, data => decodeMultiGet(data, this.#mutable, request))
  }

  async patch(id, base, revision, price) {
    this.#require('patch')
    return this.#transport.call('patch', encodePatch(id, base, revision, price), decodeTicket)
  }

  async total() {
    return this.#transport.call('total', undefined, decodeTotal)
  }

  async *#pages(operation, payload) {
    const decode = data => decodePage(data, this.#mutable, operation === 'ids_above')
    // A conflicting first call has no cursor. The last page releases it in Rust.
    let page = await this.#transport.call(operation, payload, decode)
    let failure
    try {
      yield page.rows
      while (page.more) {
        await setImmediate()
        page = await this.#transport.call('next', undefined, decode)
        yield page.rows
      }
    } catch (error) {
      failure = error
      throw error
    } finally {
      if (page.more && !this.#closing) {
        try {
          await this.#transport.call('finish', undefined, decodeEmpty)
        } catch (error) {
          // A broken connection can also reject cleanup. Keep the original cause.
          if (!failure) throw error
        }
      }
    }
  }

  async #collect(operation, payload) {
    const rows = []
    for await (const page of this.#pages(operation, payload)) rows.push(...page)
    return rows
  }

  async scan() {
    return this.#collect('scan')
  }

  async *columnBatches(size = 1024, timestamps = true) {
    if (this.#mutable) throw new BridgeError('Unsupported')
    for (const name of ['stream', 'resume', 'cancel']) this.#require(name)
    const transport = this.#transport
    let token = 0n
    const decode = data => decodeColumns(data, size, timestamps, token)
    let page = await transport.call('stream', streamRequest(size, timestamps), decode)
    const owner = {}
    while (page.token) {
      token = page.token
      abandoned.register(owner, { transport, token }, owner)
      let advanced = false
      try {
        yield page.batch
        advanced = true
      } finally {
        abandoned.unregister(owner)
        if (!advanced && !this.#closing) await transport.call('cancel', u64(token), decodeEmpty)
      }
      page = await transport.call('resume', u64(token), decode)
    }
    if (page.batch.ids.length) yield page.batch
  }

  async *stream(size = 1024) {
    for await (const batch of this.columnBatches(size)) {
      yield Array.from(batch.ids, (id, i) => ({
        id, price: batch.price(i), timestampNs: batch.timestampsNs[i]
      }))
    }
  }

  async above(price) {
    return this.#collect('above', minimum(price))
  }

  async idsAbove(price) {
    return this.#collect('ids_above', minimum(price))
  }

  async *batches(size = 1024) {
    if (!Number.isSafeInteger(size) || size < 1) throw new BridgeError('InvalidSchema')
    let batch = []
    for await (const page of this.#pages('scan')) {
      for (const row of page) {
        batch.push(row)
        if (batch.length === size) {
          yield batch
          batch = []
        }
      }
    }
    if (batch.length) yield batch
  }
}
