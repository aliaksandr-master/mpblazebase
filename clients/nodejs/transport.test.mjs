import assert from 'node:assert/strict'
import { Buffer } from 'node:buffer'
import childProcess from 'node:child_process'
import { EventEmitter } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { PassThrough } from 'node:stream'
import test from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { BridgeError, Client } from 'mpblaze'
import { decodeEmpty, encodeRows, u64 } from './src/codec.mjs'
import { Transport } from './src/transport.mjs'

const binary = process.env.MPB_BIN
const limit = 32 * 1024 * 1024
const readOps = 'hello,scan,get,total,above,next,finish,ids_above'
const ops = readOps + ',insert,sync,barrier'
const hello = '1.17.0\n1\nappend\n' + ops + '\ngt,count,sum'
const streamHello = hello.replace(ops, ops + ',stream,resume,cancel')

function frame(body = '', status = 0, size = Buffer.byteLength(body)) {
  const header = Buffer.alloc(12)
  header.write('MPR2')
  header.writeUInt32LE(status, 4)
  header.writeUInt32LE(size, 8)
  return Buffer.concat([header, Buffer.from(body)])
}

// Model both pipes so the test controls exact chunk boundaries and errors.
function fake(t, { greeting = hello, opened = frame(), respond } = {}) {
  const worker = new EventEmitter()
  worker.stdin = new PassThrough()
  worker.stdout = new PassThrough()
  worker.requests = []
  worker.stdout.on('close', () => worker.emit('close', 0))
  worker.stdin.on('end', () => worker.stdout.end())
  let remaining = 0
  worker.stdin.on('data', bytes => {
    if (remaining) {
      remaining -= bytes.length
      return
    }
    const op = bytes.readUInt32LE(4)
    remaining = bytes.readUInt32LE(8)
    worker.requests.push(op)
    if (op === 1) worker.stdout.write(frame(greeting))
    else if (op === 10) worker.stdout.write(opened)
    else if (respond) respond(worker, op)
    else worker.stdout.write(frame())
  })
  t.mock.method(childProcess, 'spawn', () => {
    queueMicrotask(() => worker.emit('spawn'))
    return worker
  })
  return worker
}

test('real worker holds the file until queued calls drain and close completes', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'transport-'))
  t.after(() => rm(dir, { recursive: true }))
  const path = join(dir, 'a file; $name')
  const transport = await Transport.open(path, { binary, create: true, mutable: true })
  try {
    assert.equal(transport.capabilities.profile, 'mutable')
    assert(transport.capabilities.operations.includes('patch'))
    await assert.rejects(transport.call('next'), { code: 'InvalidSnapshot' })
    const waiting = [transport.call('sync'), transport.call('get', Buffer.alloc(8))]
    const closing = Promise.all([transport.close(), transport.close()])
    await assert.rejects(transport.call('total'), { code: 'Io' })
    assert.deepEqual(await Promise.all(waiting), [Buffer.alloc(8), Buffer.alloc(0)])
    await closing
  } finally {
    await transport.close()
  }
  const reader = await Transport.open(path, { binary, readOnly: true, mutable: true })
  try {
    assert.deepEqual(reader.capabilities.operations, [...readOps.split(','), 'multi_get'])
    await assert.rejects(reader.call('patch'), { code: 'Unsupported' })
    assert.equal((await reader.call('total')).length, 25)
  } finally {
    await reader.close()
  }
})

test('invalid inputs never spawn a worker', async t => {
  const spawn = t.mock.method(childProcess, 'spawn', () => assert.fail('spawned'))
  for (const options of [null, {}, { binary: '' }, { binary: 'bad\ud800' }, { binary: 1 }, { binary, create: 1 },
    { binary, readOnly: null }, { binary, mutable: 'false' }, { binary, readOnly: true, create: true }]) {
    await assert.rejects(Transport.open('file', options), { code: 'InvalidSchema' })
  }
  for (const path of [false, null, '', 1n, 'data-\ud800.mpart', '\udc00']) {
    await assert.rejects(Transport.open(path, { binary }), { code: 'InvalidSchema' })
  }
  assert.equal(spawn.mock.callCount(), 0)
})

test('spawn failures before and after the child object exists', async () => {
  for (const executable of ['bad\0path', join(tmpdir(), 'missing-worker', 'mpblaze')]) {
    await assert.rejects(Transport.open('file', { binary: executable }), { code: 'Io' })
  }
})

test('missing child pipes tolerate a late spawn error', async t => {
  const missing = new EventEmitter()
  const partial = Object.assign(new EventEmitter(), { stdin: new PassThrough() })
  const workers = [missing, partial]
  t.mock.method(childProcess, 'spawn', () => {
    const worker = workers.shift()
    queueMicrotask(() => worker.emit('error', Object.assign(new Error(), { code: 'EMFILE' })))
    return worker
  })
  for (let i = 0; i < 2; i++) {
    await assert.rejects(Transport.open('file', { binary }), { code: 'Io' })
  }
  assert(partial.stdin.destroyed)
})

test('reject incompatible declarations before confirming create', async t => {
  const malformed = [
    hello + '\n', hello.replace('1.17.0', '1.16.99'), hello.replace('1.17.0', '3.0.0'),
    hello.replace('1.17.0', '2.00.0'), hello.replace('1.17.0', '2.0.0-rc.1'),
    hello.replace('1.17.0', '1.017.0'), hello.replace('1.17.0', '1.17.00'),
    hello.replace('\n1\n', '\n2\n'), hello.replace('append', 'mutable'),
    hello.replace(ops, readOps), hello.replace(ops, ops + ',patch'), hello.replace(ops, ops + ',open'),
    hello.replace(ops, ops + ',scan'), hello.replace('scan', 'Scan'), hello.replace('get,', ''),
    hello.replace(',count', ''), hello + ',sum', hello + ',', hello + ',bad-name',
    Buffer.concat([Buffer.from(hello.slice(0, -1)), Buffer.from([0xed])]),
  ]
  for (const [index, greeting] of malformed.entries()) {
    await t.test(String(index), async t => {
      const worker = fake(t, { greeting })
      await assert.rejects(Transport.open('file', { binary, create: true }), { code: 'Unsupported' })
      assert.deepEqual(worker.requests, [1])
      assert(worker.stdout.destroyed && worker.stdin.destroyed)
    })
  }
})

test('both worker generations negotiate the same Trade protocol', async t => {
  for (const core of ['1.17.0', '1.23.0', '2.0.0', '2.1.3']) {
    await t.test(core, async t => {
      fake(t, { greeting: hello.replace('1.17.0', core) })
      const transport = await Transport.open('file', { binary })
      assert.equal(transport.capabilities.coreVersion, core)
      await transport.close()
    })
  }
})

test('capabilities are frozen and additional names never dispatch', async t => {
  const greeting = hello.replace('1.17.0', '1.23.4').replace(ops, ops + ',new_op') + ',more'
  const worker = fake(t, { greeting })
  const transport = await Transport.open('file', { binary })
  const caps = transport.capabilities
  assert.equal(caps.coreVersion, '1.23.4')
  assert.equal(caps.registryVersion, 1)
  assert(caps.operations.includes('new_op'))
  assert(caps.functions.includes('more'))
  for (const value of [caps, caps.operations, caps.functions]) assert(Object.isFrozen(value))
  for (const name of ['hello', 'open', 'patch', 'new_op', 'constructor']) {
    await assert.rejects(transport.call(name), { code: 'Unsupported' })
  }
  assert.deepEqual(worker.requests, [1, 10])
  await transport.close()
})

const multiHello = hello.replace(ops, ops + ',multi_get')

test('multiGet never falls back to repeated get calls on older workers', async t => {
  const worker = fake(t)
  await using db = await Client.open('file', { binary })
  await assert.rejects(db.multiGet([1n]), { code: 'Unsupported' })
  await assert.rejects(db.multiGet([]), { code: 'Unsupported' })
  assert.equal(await db.get(1n), null)
  assert.deepEqual(worker.requests, [1, 10, 5])
})

test('multiGet validates the whole request before dispatch', async t => {
  const worker = fake(t, { greeting: multiHello })
  await using db = await Client.open('file', { binary })
  const throwing = new Proxy([1n], { get() { throw new Error('bad getter') } })
  for (const ids of [null, 1n, [1n, 1], [2 ** 53], [1.5], [-1n], [1n << 64n], Array(1), throwing]) {
    await assert.rejects(db.multiGet(ids), { code: 'InvalidSchema' })
  }
  await assert.rejects(db.multiGet(Array(8193)), { code: 'Backpressure' })
  assert.deepEqual(worker.requests, [1, 10])
})

test('multiGet validates hits against transmitted IDs and keeps slot errors local', async t => {
  const id = (1n << 64n) - 1n
  const row = { id, price: null, timestampNs: -1n }
  const body = Buffer.concat([Buffer.of(4, 0, 0, 0, 255), encodeRows([row], false), Buffer.of(0, 5, 11)])
  const replies = [frame(body), frame('', 4), frame(Buffer.alloc(4))]
  const worker = fake(t, { greeting: multiHello, respond: ({ stdout }) => stdout.write(replies.shift()) })
  await using db = await Client.open('file', { binary })
  const chunks = []
  worker.stdin.on('data', chunk => chunks.push(chunk))
  const ids = [id, 0n, 9n, 10n]
  const pending = db.multiGet(ids)
  ids.fill(3n)
  ids.pop()
  const [hit, miss, conflict, unknown] = await pending
  assert.deepEqual(chunks[1], Buffer.concat([Buffer.of(4, 0, 0, 0), u64(id), u64(0n), u64(9n), u64(10n)]))
  assert.deepEqual(hit, { row, token: null })
  assert.equal(miss, null)
  assert(conflict instanceof BridgeError && unknown instanceof BridgeError)
  assert.equal(conflict.code, 'Conflict')
  assert.equal(unknown.code, 'UnknownOutcome')
  await assert.rejects(db.multiGet([1n]), { code: 'Corrupt' })
  assert.deepEqual(await db.multiGet([]), [])
  assert.deepEqual(worker.requests, [1, 10, 14, 14, 14])
})

test('multiGet rejects contradictory slots for a repeated key', async t => {
  const greeting = multiHello.replace('append', 'mutable').replace(ops, ops + ',patch')
  const rows = encodeRows([{ id: 1n, price: null, timestampNs: 0n, revision: 4n }], true)
  const hit = seq => Buffer.concat([Buffer.of(255), rows, u64(seq), Buffer.alloc(4)])
  for (const [name, second] of [['miss', Buffer.of(0)], ['token', hit(2n)]]) {
    await t.test(name, async t => {
      const body = Buffer.concat([Buffer.of(2, 0, 0, 0), hit(1n), second])
      fake(t, { greeting, respond: ({ stdout }) => stdout.write(frame(body)) })
      await using db = await Client.open('file', { binary, mutable: true })
      await assert.rejects(db.multiGet([1n, 1n]), { code: 'UnknownOutcome' })
      await assert.rejects(db.get(1n), { code: 'Io' })
    })
  }
})

test('multiGet closes the session on a malformed slot or batch', async t => {
  const row = { id: 1n, price: null, timestampNs: 0n, revision: 4n }
  const greeting = multiHello.replace('append', 'mutable').replace(ops, ops + ',patch')
  const hit = Buffer.concat([Buffer.of(1, 0, 0, 0, 255), encodeRows([row], true)])
  const token = Buffer.concat([u64(1n), Buffer.alloc(4)])
  const cases = {
    'short count': Buffer.alloc(3),
    'wrong count': Buffer.alloc(4),
    'missing tag': hit.subarray(0, 4),
    'unknown tag': Buffer.of(1, 0, 0, 0, 13),
    'extra bytes': Buffer.of(1, 0, 0, 0, 0, 5),
    'missing hit': hit.subarray(0, 5),
    'wrong key': Buffer.concat([hit, token]).fill(2, 9, 10),
    'short token': Buffer.concat([hit, token.subarray(0, -1)]),
    'zero commit': Buffer.concat([hit, Buffer.alloc(12)]),
  }
  for (const [name, body] of Object.entries(cases)) {
    await t.test(name, async t => {
      const worker = fake(t, { greeting, respond: ({ stdout }) => stdout.write(frame(body)) })
      await using db = await Client.open('file', { binary, mutable: true })
      await assert.rejects(db.multiGet([1n]), { code: 'UnknownOutcome' })
      await assert.rejects(db.get(1n), { code: 'Io' })
      assert.deepEqual(worker.requests, [1, 10, 14])
    })
  }
})

test('opening failure closes both pipes and preserves framed errors', async t => {
  const worker = fake(t, { opened: frame('', 2) })
  await assert.rejects(Transport.open('file', { binary }), { code: 'ContractMismatch' })
  assert.deepEqual(worker.requests, [1, 10])
  assert(worker.stdout.destroyed && worker.stdin.destroyed)
})

test('nonempty open response poisons the channel', async t => {
  const worker = fake(t, { opened: frame('extra') })
  await assert.rejects(Transport.open('file', { binary }), { code: 'UnknownOutcome' })
  assert(worker.stdout.destroyed && worker.stdin.destroyed)
})

test('fragmented replies are serialized and application errors keep framing', async t => {
  const replies = [frame('abc'), frame('', 5), frame('', 11), frame('defg')]
  let active = 0
  let peak = 0
  fake(t, {
    async respond({ stdout }) {
      peak = Math.max(peak, ++active)
      for (const byte of replies.shift()) {
        await setImmediate()
        stdout.write(Buffer.of(byte))
      }
      active--
    }
  })
  const transport = await Transport.open('file', { binary })
  const [first, , , last] = await Promise.all([
    transport.call('scan'),
    assert.rejects(transport.call('scan'), { code: 'Conflict' }),
    assert.rejects(transport.call('insert'), { code: 'UnknownOutcome' }),
    transport.call('total')
  ])
  assert.equal(peak, 1)
  assert.deepEqual(first, Buffer.from('abc'))
  assert.deepEqual(last, Buffer.from('defg'))
  await transport.close()
})

test('no retries or writes after transport failure', async t => {
  const faults = {
    'bad magic': ({ stdout }) => stdout.write(Buffer.alloc(12)),
    'short header': ({ stdout }) => stdout.end(frame().subarray(0, 8)),
    'short body': ({ stdout }) => stdout.end(frame('ab', 0, 3)),
    'oversized body': ({ stdout }) => stdout.write(frame('', 0, limit + 1)),
    'unknown status': ({ stdout }) => stdout.write(frame('', 13)),
    'body on error': ({ stdout }) => stdout.write(frame('error', 5)),
    'extra bytes': ({ stdout }) => stdout.write(frame('x', 0, 0)),
    'lost reply': ({ stdout }) => stdout.end(),
    'read failure': ({ stdout }) => stdout.destroy(new Error('read')),
    'write failure': ({ stdin }) => stdin.destroy(new Error('write')),
    'decode failure': ({ stdout }) => stdout.write(frame('invalid')),
  }
  for (const [name, respond] of Object.entries(faults)) {
    await t.test(name, async t => {
      const worker = fake(t, { respond })
      const transport = await Transport.open('file', { binary })
      await Promise.all([
        assert.rejects(transport.call('insert', Buffer.alloc(1), decodeEmpty), { code: 'UnknownOutcome' }),
        assert.rejects(transport.call('sync'), { code: 'Io' })
      ])
      await assert.rejects(transport.call('get'), { code: 'Io' })
      await transport.close()
      assert.deepEqual(worker.requests, [1, 10, 2])
    })
  }
})

test('synchronous write failure settles its reply promise', async t => {
  const worker = fake(t)
  const transport = await Transport.open('file', { binary })
  t.mock.method(worker.stdin, 'write', () => { throw new Error('write') })
  await assert.rejects(transport.call('sync'), { code: 'UnknownOutcome' })
  await transport.close()
})

test('unsolicited output cannot be mistaken for a subsequent reply', async t => {
  const worker = fake(t)
  const transport = await Transport.open('file', { binary })
  worker.stdout.write(frame())
  await assert.rejects(transport.call('total'), { code: 'Io' })
  await transport.close()
})

test('a failed cursor release closes the session', async t => {
  fake(t, { respond: ({ stdout }) => stdout.write(frame('', 12)) })
  const transport = await Transport.open('file', { binary })
  await assert.rejects(transport.call('finish'), { code: 'Io' })
  await assert.rejects(transport.call('total'), { code: 'Io' })
  await transport.close()
})

test('an incomplete stream capability never issues a request', async t => {
  const worker = fake(t, { greeting: hello.replace(ops, ops + ',stream,resume') })
  await using client = await Client.open('file', { binary })
  await assert.rejects(client.columnBatches().next(), { code: 'Unsupported' })
  assert.deepEqual(worker.requests, [1, 10])
})

test('a crashed worker cannot replay a continuation or invalidate the first page', async t => {
  const page = Buffer.alloc(24 + 32 + 1)
  page.writeBigUInt64LE(1n)
  page.writeUInt32LE(1, 8)
  page.writeUInt32LE(32, 12)
  page.writeBigUInt64LE(42n, 24)
  const worker = fake(t, {
    greeting: streamHello,
    respond({ stdout }, op) {
      if (op === 15) stdout.write(frame(page))
      else stdout.end(frame(page).subarray(0, 14))
    }
  })
  await using client = await Client.open('file', { binary })
  const pages = client.columnBatches()
  const first = (await pages.next()).value
  await assert.rejects(pages.next(), { code: 'UnknownOutcome' })
  await assert.rejects(client.scan(), { code: 'Io' })
  assert.deepEqual(worker.requests, [1, 10, 15, 16])
  assert.equal(first.ids[0], 42n)
})

test('bounded queue reserves one request for cursor advancement or cleanup', async t => {
  const worker = fake(t, { greeting: streamHello })
  const transport = await Transport.open('file', { binary })
  for (const cursor of ['next', 'finish', 'cancel', 'resume']) {
    const data = cursor === 'next' || cursor === 'finish' ? undefined : u64(1n)
    const calls = Array.from({ length: 64 }, () => transport.call('total'))
    const overflow = assert.rejects(transport.call('sync'), { code: 'Backpressure' })
    calls.push(transport.call(cursor, data))
    calls.push(assert.rejects(transport.call(cursor, data), { code: 'Backpressure' }))
    await Promise.all([...calls, overflow])
  }
  assert.equal(worker.requests.length, 2 + 65 * 4)
  await transport.close()
})

test('payload limit bounds the queued bytes independently of request count', async t => {
  fake(t, { greeting: streamHello })
  const transport = await Transport.open('file', { binary })
  const buffer = Buffer.alloc(limit + 1)
  await assert.rejects(transport.call('insert', buffer), { code: 'InvalidSchema' })
  await assert.rejects(transport.call('insert', 'text'), { code: 'InvalidSchema' })
  await Promise.all([
    transport.call('insert', buffer.subarray(0, limit)),
    assert.rejects(transport.call('insert', Buffer.alloc(1)), { code: 'Backpressure' }),
    transport.call('finish'),
    transport.call('cancel', u64(2n))
  ])
  await transport.call('insert', Buffer.alloc(1))
  await transport.close()
})
