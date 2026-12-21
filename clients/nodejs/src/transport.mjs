import { Buffer } from 'node:buffer'
import childProcess from 'node:child_process'
import { once } from 'node:events'
import { BridgeError, decodeEmpty, errorCodes } from './codec.mjs'

const operations = {
  hello: 1, insert: 2, sync: 3, scan: 4, get: 5, patch: 6, total: 7,
  above: 8, barrier: 9, open: 10, next: 11, finish: 12, ids_above: 13, multi_get: 14,
  stream: 15, resume: 16, cancel: 17,
}
const optional = new Set(['multi_get', 'stream', 'resume', 'cancel'])
const maxPayload = 32 * 1024 * 1024
const maxRequests = 64
const headerSize = 12
const replyMagic = Buffer.from('MPR2')
const empty = Buffer.alloc(0)

function names(value) {
  const list = value.split(',')
  if (new Set(list).size !== list.length || !list.every(name => /^[a-z][a-z0-9_]*$/.test(name))) {
    throw new BridgeError('Unsupported')
  }
  return Object.freeze(list)
}

function negotiate(reply, profile, readOnly) {
  // Latin-1 preserves high bits so non-ASCII bytes never alias valid names.
  const fields = reply.toString('latin1').split('\n', 6)
  const [coreVersion, registry, actual, ops, functions] = fields
  const version = /^([12])\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$/.exec(coreVersion)
  if (fields.length !== 5 || !version || (version[1] === '1' && Number(version[2]) < 17)
      || registry !== '1' || actual !== profile) {
    throw new BridgeError('Unsupported')
  }
  const advertised = names(ops)
  const available = names(functions)
  const required = new Set(['hello', 'get', 'total', 'scan', 'above', 'next', 'finish', 'ids_above'])
  if (!readOnly) {
    for (const name of ['insert', 'sync', 'barrier']) required.add(name)
    if (profile === 'mutable') required.add('patch')
  }
  if (Object.keys(operations).some(name => !optional.has(name) && advertised.includes(name) !== required.has(name))
      || !['gt', 'count', 'sum'].every(name => available.includes(name))) {
    throw new BridgeError('Unsupported')
  }
  return Object.freeze({
    coreVersion, registryVersion: 1, profile, operations: advertised, functions: available,
  })
}

// Exactly one frame may arrive per request. Copy each fragment once and allocate
// the body only after checking the entire fixed-size header.
class Reply {
  #header = Buffer.alloc(headerSize)
  #offset = 0
  body
  status
  result = Promise.withResolvers()

  push(chunk) {
    let start = 0
    if (!this.body) {
      start = chunk.copy(this.#header, this.#offset)
      this.#offset += start
      if (this.#offset < headerSize) return false
      this.status = this.#header.readUInt32LE(4)
      const length = this.#header.readUInt32LE(8)
      if (!this.#header.subarray(0, 4).equals(replyMagic) || this.status >= errorCodes.length
          || length > maxPayload || (this.status && length)) {
        throw new BridgeError('UnknownOutcome')
      }
      this.body = Buffer.alloc(length)
      this.#offset = 0
    }
    if (chunk.length - start > this.body.length - this.#offset) throw new BridgeError('UnknownOutcome')
    this.#offset += chunk.copy(this.body, this.#offset, start)
    return this.#offset === this.body.length
  }
}

export class Transport {
  #worker
  #closed
  #capabilities
  #failed = false
  #closing
  #pending
  #tail = Promise.resolve()
  #requests = 0
  #bytes = 0

  static async open(path, options) {
    const { binary, mutable = false, create = false, readOnly = false } = options ?? {}
    if ([mutable, create, readOnly].some(flag => typeof flag !== 'boolean') || (create && readOnly)
        || typeof path !== 'string' || !path || !path.isWellFormed()
        || typeof binary !== 'string' || !binary || !binary.isWellFormed()) {
      throw new BridgeError('InvalidSchema')
    }
    const profile = mutable ? 'mutable' : 'append'
    const mode = create ? 'create' : readOnly ? 'read' : 'open'
    let transport
    try {
      const worker = childProcess.spawn(binary, ['bridge', mode, profile, path], {
        stdio: ['pipe', 'pipe', 'ignore'],
      })
      transport = new Transport(worker)
      await once(worker, 'spawn')
      const hello = await transport.#exchange(operations.hello, empty, bytes => bytes)
      transport.#capabilities = negotiate(hello, profile, readOnly)
      await transport.#exchange(operations.open, empty, decodeEmpty)
      return transport
    } catch (error) {
      if (transport) {
        transport.#abort()
        await transport.#closed
      }
      throw error instanceof BridgeError ? error : new BridgeError('Io')
    }
  }

  constructor(worker) {
    this.#worker = worker
    this.#closed = new Promise(resolve => worker.once('close', resolve))
    const abort = () => this.#abort()
    worker.on('error', abort)
    worker.stdin?.on('error', abort)
    worker.stdout?.on('error', abort)
    // Resource exhaustion can report an asynchronous spawn error without pipes.
    if (!worker.stdin || !worker.stdout) {
      this.#abort()
      throw new BridgeError('Io')
    }
    worker.stdout.on('end', abort).on('close', abort)
    worker.stdout.on('data', chunk => {
      const reply = this.#pending
      if (!reply) return this.#abort()
      try {
        if (reply.push(chunk)) {
          this.#pending = undefined
          reply.result.resolve()
        }
      } catch {
        this.#abort()
      }
    })
  }

  get capabilities() {
    return this.#capabilities
  }

  #abort() {
    if (this.#failed) return
    this.#failed = true
    this.#pending?.result.reject(new BridgeError('UnknownOutcome'))
    this.#pending = undefined
    this.#worker.stdout?.destroy()
    this.#worker.stdin?.destroy()
  }

  async #exchange(op, payload, decode) {
    if (this.#failed) throw new BridgeError('Io')
    const reply = new Reply()
    const header = Buffer.alloc(headerSize)
    header.write('MPB2')
    header.writeUInt32LE(op, 4)
    header.writeUInt32LE(payload.length, 8)
    this.#pending = reply
    try {
      const input = this.#worker.stdin
      input.cork()
      input.write(header)
      if (payload.length) input.write(payload)
      input.uncork()
    } catch {
      this.#abort()
    }
    await reply.result.promise
    if (reply.status) {
      // Other application errors preserve framing. A failed cleanup could
      // strand the only cursor with no owner to release it.
      if (op === operations.finish || op === operations.cancel) this.#abort()
      throw new BridgeError(errorCodes[reply.status])
    }
    try {
      return decode(reply.body)
    } catch {
      this.#abort()
      throw new BridgeError('UnknownOutcome')
    }
  }

  async call(name, payload = empty, decode = bytes => bytes) {
    if (this.#closing || this.#failed) throw new BridgeError('Io')
    if (!Object.hasOwn(operations, name) || name === 'hello' || !this.#capabilities.operations.includes(name)) {
      throw new BridgeError('Unsupported')
    }
    if (!Buffer.isBuffer(payload) || payload.length > maxPayload) throw new BridgeError('InvalidSchema')
    // Reserve one request and up to one token for the sole cursor owner.
    const token = (name === 'resume' || name === 'cancel') && payload.length === 8
    const cursor = name === 'next' || name === 'finish' || token
    if (this.#requests >= maxRequests + Number(cursor) || this.#bytes + payload.length > maxPayload + (token ? 8 : 0)) {
      throw new BridgeError('Backpressure')
    }
    this.#requests++
    this.#bytes += payload.length
    const previous = this.#tail
    const slot = Promise.withResolvers()
    this.#tail = slot.promise
    try {
      await previous
      return await this.#exchange(operations[name], payload, decode)
    } finally {
      this.#requests--
      this.#bytes -= payload.length
      slot.resolve()
    }
  }

  async close() {
    this.#closing ??= this.#tail.then(() => {
      this.#worker.stdin.end()
      return this.#closed
    })
    await this.#closing
  }
}
