import assert from 'node:assert/strict'
import { getEventListeners } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { BridgeError, Client, version } from 'mpblaze'
import { Transport } from './src/transport.mjs'

const binary = process.env.MPB_BIN
const price = coefficient => ({ coefficient, scale: 4 })
const trade = { id: 9007199254740993n, price: price(123400n), timestampNs: 1700000000000000001n }
const invalid = { code: 'InvalidSchema' }
const unavailable = { code: 'Unsupported' }
const conflict = { code: 'Conflict' }

async function partition(t) {
  const directory = await mkdtemp(join(tmpdir(), 'trade-client-'))
  t.after(() => rm(directory, { recursive: true }))
  return join(directory, 'trades.mpart')
}

test('append-only and read-only clients preserve exact values, nulls and zero', async t => {
  const path = await partition(t)
  const rows = [
    trade,
    { id: trade.id + 1n, price: null, timestampNs: -1n },
    { id: trade.id + 2n, price: price(0n), timestampNs: 0n }
  ]
  assert.equal(version, '1.1.0')
  assert.throws(() => new Client(), invalid)
  await using writer = await Client.open(path, { binary, create: true })
  assert.match(writer.capabilities.coreVersion, /^2\./)
  const { profile, registryVersion, operations, functions } = writer.capabilities
  assert.equal(profile, 'append')
  assert.equal(registryVersion, 1)
  assert.ok(functions.includes('gt'))
  assert.ok(!operations.includes('patch'))
  assert.deepEqual(await writer.scan(), [])
  assert.deepEqual(await Array.fromAsync(writer.batches()), [])
  assert.deepEqual(await writer.total(), { count: 0n, sum: null })
  assert.equal(await writer.sync(), 0n)
  const ticket = await writer.insert(rows)
  assert.equal(ticket, 1n)
  assert.equal(await writer.barrier(ticket), ticket)
  assert.equal(await writer.sync(), ticket)
  assert.equal(await writer.get(7n), null)
  const found = await writer.get(trade.id)
  assert.deepEqual(found, { row: trade, token: null })
  await assert.rejects(writer.patch(trade.id, found.token, 1n, price(5n)), unavailable)
  await writer.close()
  await assert.rejects(writer.scan(), { code: 'Io' })
  await assert.rejects(writer.sync(), { code: 'Io' })

  await using reader = await Client.open(path, { binary, readOnly: true })
  assert.deepEqual(await reader.scan(), rows)
  assert.deepEqual(await Array.fromAsync(reader.batches(2)), [rows.slice(0, 2), rows.slice(2)])
  assert.deepEqual(await reader.above(price(0n)), [trade])
  assert.deepEqual(await reader.idsAbove(price(-1n)), [trade.id, rows[2].id])
  assert.deepEqual(await reader.total(), { count: 3n, sum: trade.price })
  await assert.rejects(reader.insert([]), unavailable)
  await assert.rejects(reader.sync(), unavailable)
  await assert.rejects(reader.barrier(1), unavailable)
  await assert.rejects(reader.patch(), unavailable)
})

test('multiGet preserves order, duplicates, misses and conflicts in one snapshot', async t => {
  const path = await partition(t)
  await using writer = await Client.open(path, { binary, create: true })
  const missingPrice = { ...trade, id: (1n << 64n) - 1n, price: null }
  const duplicate = { ...trade, id: 9n }
  await writer.insert([trade, duplicate, missingPrice, duplicate])
  const ids = [trade.id, 0n, trade.id, 9n, missingPrice.id]
  const result = await writer.multiGet(ids)
  assert.equal(result.length, ids.length)
  assert.equal(result[1], null)
  assert(result[3] instanceof BridgeError)
  assert.equal(result[3].code, 'Conflict')
  assert.deepEqual(result[4], await writer.get(missingPrice.id))
  assert.deepEqual(result[0], await writer.get(trade.id))
  assert.deepEqual(result[2], result[0])
  assert.notEqual(result[2].row, result[0].row)
  await writer.sync()
  await writer.close()

  await using reader = await Client.open(path, { binary, readOnly: true })
  assert.deepEqual(await reader.multiGet([]), [])
  const full = await reader.multiGet(Array(8192).fill(trade.id))
  assert.equal(full.length, 8192)
  assert.deepEqual(full.at(-1), result[0])
})

test('a mutable patch requires the matching token and survives reopen', async t => {
  const path = await partition(t)
  const options = { binary, mutable: true }
  const row = { ...trade, revision: 4n }
  const token = { revision: 4n, commitSeq: 1n, opIndex: 0 }
  const changed = price(123500n)
  await using writer = await Client.open(path, { ...options, create: true })
  await assert.rejects(writer.insert([trade]), invalid)
  assert.equal(await writer.insert([row]), 1n)
  assert.deepEqual(await writer.get(trade.id), { row, token })
  assert.deepEqual(await writer.multiGet([trade.id]), [{ row, token }])
  await assert.rejects(writer.patch(trade.id, null, 5n, changed), invalid)
  const patch = () => writer.patch(trade.id, token, 5n, changed)
  const [first, second] = await Promise.allSettled([patch(), patch()])
  assert.deepEqual(first, { status: 'fulfilled', value: 2n })
  assert.equal(second.status, 'rejected')
  assert.ok(second.reason instanceof BridgeError)
  assert.equal(second.reason.code, 'Conflict')
  assert.equal(await writer.barrier(2n), 2n)
  await writer.close()

  await using reader = await Client.open(path, { ...options, readOnly: true })
  await assert.rejects(reader.patch(trade.id, null, 6n, changed), unavailable)
  const updated = { ...trade, price: changed, revision: 5n }
  const latest = await reader.get(trade.id)
  assert.deepEqual(latest, {
    row: updated, token: { revision: 5n, commitSeq: 2n, opIndex: 0 }
  })
  assert.deepEqual(await reader.multiGet([trade.id, 0n, trade.id]), [latest, null, latest])
  assert.deepEqual(await reader.scan(), [updated])
  assert.deepEqual(await reader.total(), { count: 1n, sum: changed })
})

test('local validation rejects in promises before admitting any rows', async t => {
  const path = await partition(t)
  await using db = await Client.open(path, { binary, create: true })
  for (const change of [
    { id: Number(trade.id) }, { id: 1 }, { id: 1n << 64n }, { timestampNs: 0 },
    { price: price(0) }, { price: { coefficient: 1n, scale: 3 } }, { revision: 0n }
  ]) {
    await assert.rejects(db.insert([trade, { ...trade, ...change }]), invalid)
  }
  for (const size of [false, 0, -1, 0.1, '1', 1n, 2 ** 53]) {
    await assert.rejects(db.batches(size).next(), invalid)
  }
  await assert.rejects(db.get(1), invalid)
  await assert.rejects(db.barrier(1), invalid)
  await assert.rejects(db.above(price(10n ** 38n)), invalid)
  await assert.rejects(db.idsAbove(price(-(10n ** 38n))), invalid)
  assert.deepEqual(await db.scan(), [])
})

test('cancelling a wait leaves the response stream synchronized, even on a late error', async t => {
  await using db = await Client.open(await partition(t), { binary, create: true })
  const ticket = await db.insert([trade])
  await assert.rejects(db.barrier(ticket, { signal: {} }), invalid)
  const reason = new Error('stop waiting')
  await assert.rejects(db.barrier(ticket, { signal: AbortSignal.abort(reason) }), e => e === reason)
  for (const target of [ticket, ticket + 1n]) {
    const controller = new AbortController()
    const { signal } = controller
    const pending = db.barrier(target, { signal })
    assert.equal(getEventListeners(signal, 'abort').length, 1)
    controller.abort(reason)
    await assert.rejects(pending, e => e === reason)
    assert.equal(getEventListeners(signal, 'abort').length, 0)
    const live = new AbortController().signal
    assert.equal(await db.barrier(ticket, { signal: live }), ticket)
    assert.equal(getEventListeners(live, 'abort').length, 0)
    await assert.rejects(db.barrier(0n, { signal: live }), conflict)
    assert.equal(getEventListeners(live, 'abort').length, 0)
  }
  assert.deepEqual(await db.scan(), [trade])
})

function snapshot() {
  return Array.from({ length: 8193 }, (_, i) => ({ ...trade, id: BigInt(i) }))
}

test('only the owning iterator releases the cursor, and batches outlive GC and close', async t => {
  await using db = await Client.open(await partition(t), { binary, create: true })
  const rows = snapshot()
  await db.insert(rows)
  const stream = db.batches(1000)
  assert.deepEqual((await stream.next()).value, rows.slice(0, 1000))
  await assert.rejects(db.batches().next(), conflict)
  await assert.rejects(db.above(price(0n)), conflict)
  await assert.rejects(db.scan(), conflict)
  await db.insert([{ ...trade, price: null }])
  const rest = await Array.fromAsync(stream)
  assert.deepEqual(rest.map(batch => batch.length), [1000, 1000, 1000, 1000, 1000, 1000, 1000, 193])
  assert.deepEqual(rest.flat(), rows.slice(1000))
  assert.deepEqual(await db.above(price(0n)), rows)
  assert.deepEqual(await db.idsAbove(price(0n)), rows.map(row => row.id))

  const first = db.batches()
  const held = (await first.next()).value
  await first.return()
  await setImmediate()
  global.gc()
  assert.deepEqual(held, rows.slice(0, 1024))
  const previous = db.batches(rows.length)
  assert.deepEqual((await previous.next()).value, rows)
  const current = db.batches(1)
  await current.next()
  await previous.return()
  await assert.rejects(db.scan(), conflict)
  await current.return()
  for await (const batch of db.batches()) {
    assert.deepEqual(batch, held)
    break
  }
  assert.equal((await db.scan()).length, rows.length + 1)
  const last = db.batches()
  await last.next()
  await db.close()
  await last.return()
  await setImmediate()
  global.gc()
  assert.deepEqual(held, rows.slice(0, 1024))
})

test('failed continuation attempts cleanup without masking its cause', async t => {
  await using db = await Client.open(await partition(t), { binary, create: true })
  await db.insert(snapshot())
  const call = Transport.prototype.call
  const failures = []
  t.mock.method(Transport.prototype, 'call', async function (name, ...args) {
    if (name === 'next') {
      failures.push(name)
      throw new BridgeError('UnknownOutcome')
    }
    const result = await call.call(this, name, ...args)
    if (name === 'finish') {
      failures.push(name)
      throw new BridgeError('Io')
    }
    return result
  })
  await assert.rejects(db.scan(), { code: 'UnknownOutcome' })
  assert.deepEqual(failures, ['next', 'finish'])
  const stream = db.batches()
  await stream.next()
  await assert.rejects(stream.return(), { code: 'Io' })
})

test('a successful frame cannot acknowledge zero or a prefix behind the ticket', async t => {
  await using db = await Client.open(await partition(t), { binary, create: true })
  t.mock.method(Transport.prototype, 'call', async (name, payload, decode) => {
    assert.equal(name, 'barrier')
    const reply = Buffer.alloc(8)
    if (payload.readBigUInt64LE() > 0n) reply.writeBigUInt64LE(1n)
    return decode(reply)
  })
  for (const ticket of [0n, 2n]) {
    await assert.rejects(db.barrier(ticket), { code: 'UnknownOutcome' })
  }
})

test('ordered columns retain each reply across resume, collection and close', async t => {
  const path = await partition(t)
  const db = await Client.open(path, { binary, create: true })
  const values = [null, price(0n), price(-(1n << 127n)), price((1n << 127n) - 1n)]
  const rows = Array.from({ length: 2051 }, (_, i) => ({
    id: trade.id + BigInt(i >> 1), price: values[i % 4], timestampNs: -(1n << 63n) + BigInt(i)
  }))
  let held, projected
  try {
    assert.deepEqual(await Array.fromAsync(db.stream()), [])
    for (const size of [false, null, 1023, 8193, 1223.5]) {
      await assert.rejects(db.stream(size).next(), invalid)
    }
    await assert.rejects(db.columnBatches(1024, 1).next(), invalid)
    await db.insert(rows)
    const iter = db.columnBatches()
    held = (await iter.next()).value
    assert.equal(held.ids.length, 1024)
    await assert.rejects(db.stream().next(), conflict)
    await assert.rejects(db.scan(), conflict)
    await db.insert([rows.at(-1)])
    const rest = await Array.fromAsync(iter)
    assert.deepEqual(rest.map(page => page.ids.length), [1024, 3])
    assert.equal(rest[1].validity[0], 6)
    assert.deepEqual((await Array.fromAsync(db.stream())).flat(), await db.scan())
    projected = (await Array.fromAsync(db.columnBatches(8192, false)))[0]
    assert.equal(projected.timestampsNs, null)
    assert.equal(projected.scale, 4)
    assert.equal(projected.ids.length, 2052)
    assert.equal(projected.coefficients.length, 16 * projected.ids.length)
    assert.equal(projected.coefficients.buffer, projected.validity.buffer)
    assert.equal(projected.coefficients.byteOffset + 16 * projected.ids.length, projected.validity.byteOffset)
    for (let i = 0; i < values.length; i++) assert.deepEqual(projected.price(i), values[i])
    for await (const batch of db.stream()) {
      assert.deepEqual(batch, rows.slice(0, 1024))
      break
    }
    assert.equal((await db.scan()).length, 2052)
    const pending = db.columnBatches()
    await pending.next()
    await db.close()
    await pending.return()
  } finally {
    await db.close()
  }
  await setImmediate()
  global.gc()
  assert.equal(held.timestampsNs[1023], rows[1023].timestampNs)
  assert.deepEqual(held.price(2), values[2])
  assert.equal(projected.ids.at(-1), rows.at(-1).id)
  await using reader = await Client.open(path, { binary, readOnly: true })
  assert.equal((await Array.fromAsync(reader.stream())).flat().length, 2052)
})

test('inversions fail late, collectors retain order, mutable profile stays on the strict API', async t => {
  await using db = await Client.open(await partition(t), { binary, create: true })
  await db.insert([trade])
  await db.insert([{ ...trade, id: 0n }])
  const pages = db.stream()
  assert.deepEqual((await pages.next()).value, [trade])
  await assert.rejects(pages.next(), { code: 'ContractMismatch' })
  assert.deepEqual((await db.scan()).map(row => row.id), [0n, trade.id])
  await using mutable = await Client.open(await partition(t), { binary, create: true, mutable: true })
  await assert.rejects(mutable.columnBatches().next(), unavailable)
})
