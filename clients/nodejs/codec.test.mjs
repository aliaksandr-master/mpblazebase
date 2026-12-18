import assert from 'node:assert/strict'
import { Buffer } from 'node:buffer'
import test from 'node:test'
import {
  BridgeError, decodeColumns, decodeEmpty, decodePage, decodePoint, decodeTicket, decodeTotal,
  encodePatch, encodeRows, minimum, u64,
} from './src/codec.mjs'

const U64_MAX = (1n << 64n) - 1n
const I64_MIN = -(1n << 63n)
const I128_MIN = -(1n << 127n)
const id = 9_007_199_254_740_993n
const price = coefficient => ({ coefficient, scale: 4 })
const trade = { id, price: price(123400n), timestampNs: 1_700_000_000_000_000_001n }
const mutable = { ...trade, revision: 4n }
const base = { revision: 4n, commitSeq: 1n, opIndex: 0 }

function reject(run, code = 'InvalidSchema') {
  assert.throws(run, error => error instanceof BridgeError && error.code === code)
}

function malformed(run) {
  reject(run, 'UnknownOutcome')
}

function hex(...fields) {
  return Buffer.from(fields.join(''), 'hex')
}

function page(data, more = 0) {
  return Buffer.concat([Buffer.of(more), data])
}

test('typed columns check stride, padding, tokens and unaligned replies', () => {
  const body = encodeRows([{ ...trade, timestampNs: -2n }], false).subarray(4)
  const header = Buffer.alloc(24)
  header.writeBigUInt64LE(2n)
  header.writeUInt32LE(1, 8)
  header.writeUInt32LE(32, 12)
  const good = Buffer.concat([header, body])
  const unaligned = Buffer.concat([Buffer.of(1), good]).subarray(1)
  const decode = data => decodeColumns(data, 1024, true, 1n)
  const { batch } = decode(unaligned)
  assert.equal(batch.timestampsNs[0], -2n)
  assert.equal(batch.ids[0], trade.id)
  assert.deepEqual(batch.price(0), trade.price)
  reject(() => batch.price(-1))
  reject(() => batch.price(1))
  malformed(() => decodeColumns(good, 1024, false, 1n))
  malformed(() => decodeColumns(good, 1024, true, 2n))
  malformed(() => decodeColumns(good, 0, true, 1n))
  for (const data of [null, Buffer.alloc(10), good.subarray(0, -1), Buffer.concat([good, Buffer.of(0)]),
    Buffer.from(good).fill(0, good.length - 1), Buffer.from(good).fill(3, good.length - 1),
    Buffer.from(header).fill(0, 8, 12)]) {
    malformed(() => decode(data))
  }
})

test('Trade fixture uses little-endian IDs, signed decimals and nanoseconds', () => {
  const expected = hex(
    '01000000', '0100000000002000', '08e20100000000000000000000000000',
    '01002a36fe9c9717', '0400000000000000', '01',
  )
  assert.deepEqual(encodeRows([mutable], true), expected)
  const point = Buffer.concat([expected, hex('0100000000000000', '00000000')])
  const decoded = decodePoint(point, true, id)
  point.fill(255)
  assert.deepEqual(decoded, { row: mutable, token: base })
  const append = encodeRows([trade], false)
  assert.deepEqual(decodePoint(append, false, id), { row: trade, token: null })
  assert.equal(decodePoint(Buffer.alloc(0), true, id), null)
  assert.deepEqual(encodePatch(id, base, 5n, price(123500n)), hex(
    '0100000000002000', '0400000000000000', '0100000000000000',
    '00000000', '0500000000000000', '6ce20100000000000000000000000000',
  ))
})

test('columns preserve extreme values and validity across byte boundaries', () => {
  const rows = [
    { id: 0n, price: null, timestampNs: I64_MIN },
    { id: U64_MAX, price: price(I128_MIN), timestampNs: -I64_MIN - 1n },
    { id: 1n, price: price(-I128_MIN - 1n), timestampNs: -1n },
    { id: 2n, price: price(0n), timestampNs: 0n },
    ...Array(4).fill({ ...trade, price: null }),
    { id, price: price(-1n), timestampNs: 1n },
  ]
  const data = encodeRows(rows, false)
  assert.deepEqual(data.subarray(-2), Buffer.of(0x0e, 1))
  assert.deepEqual(data.subarray(4 + 9 * 8, 4 + 9 * 8 + 16), Buffer.alloc(16))
  const payload = page(data, 1)
  const result = decodePage(payload, false)
  payload.fill(255)
  assert.deepEqual(result, { more: true, rows })
  const versioned = rows.map(row => ({ ...row, revision: U64_MAX }))
  assert.deepEqual(decodePage(page(encodeRows(versioned, true)), true),
    { more: false, rows: versioned })
})

test('inserts and patches use i128 while view thresholds require decimal(38,4)', () => {
  assert.deepEqual(minimum(price(-1n)), Buffer.alloc(16, 255))
  const limit = 10n ** 38n
  for (const sign of [-1n, 1n]) {
    const raw = sign * (limit - 1n)
    assert.deepEqual(minimum(price(raw)), encodePatch(id, base, 5n, price(raw)).subarray(36))
    reject(() => minimum(price(sign * limit)))
    assert.equal(encodePatch(id, base, 5n, price(sign * limit)).length, 52)
  }
  for (const value of [
    null, undefined, [], 4, price(1), price('0'), price(I128_MIN - 1n), price(-I128_MIN),
    { coefficient: 1n, scale: 4n }, { coefficient: 1n, scale: 0 },
  ]) {
    reject(() => minimum(value))
    reject(() => encodePatch(id, base, 5n, value))
    if (value !== null) reject(() => encodeRows([{ ...trade, price: value }], false))
  }
})

test('rejects coercion and incorrect types or ranges in every wide field', () => {
  for (const value of [0, Number(id), null, undefined, 1.5, '4', -1n, U64_MAX + 1n]) {
    reject(() => u64(value))
    reject(() => encodeRows([{ ...trade, id: value }], false))
    reject(() => encodeRows([{ ...trade, revision: value }], true))
    reject(() => encodePatch(value, base, 5n, trade.price))
    reject(() => encodePatch(id, { ...base, revision: value }, 5n, trade.price))
    reject(() => encodePatch(id, { ...base, commitSeq: value }, 5n, trade.price))
    reject(() => encodePatch(id, base, value, trade.price))
  }
  for (const timestampNs of [0, undefined, I64_MIN - 1n, -I64_MIN]) {
    reject(() => encodeRows([{ ...trade, timestampNs }], false))
  }
  for (const opIndex of [-1, 2 ** 32, 1.2, 1n, '3', NaN, undefined]) {
    reject(() => encodePatch(id, { ...base, opIndex }, 5n, trade.price))
  }
  reject(() => encodePatch(id, null, 5n, trade.price))
  const max = { revision: U64_MAX, commitSeq: U64_MAX, opIndex: 0xffff_ffff }
  assert.deepEqual(encodePatch(U64_MAX, max, U64_MAX, price(-1n)), Buffer.alloc(52, 255))
})

test('insert counts are bounded before allocation and every row matches the profile', () => {
  for (const rows of [null, {}, [], [null], Array(1), Array(200_001), [trade, mutable]]) {
    reject(() => encodeRows(rows, false))
  }
  reject(() => encodeRows([mutable, trade], true))
  assert.equal(encodeRows(Array(200_000).fill(trade), false).length, 6_425_004)
  for (const length of [-2, 1.1, 1n, '1']) {
    reject(() => encodeRows(new Proxy([], { get: () => length }), false))
  }
})

test('reads array length, indexed rows and nested fields exactly once per encoding', () => {
  function once(target) {
    const seen = new Set()
    return new Proxy(target, {
      get(object, key) {
        assert(!seen.has(key), 'Repeated access: ' + String(key))
        seen.add(key)
        return object[key]
      },
    })
  }
  const row = once({ ...mutable, price: once(mutable.price) })
  assert.deepEqual(encodeRows(once([row]), true), encodeRows([mutable], true))
  assert.deepEqual(encodePatch(id, once(base), 5n, once(trade.price)),
    encodePatch(id, base, 5n, trade.price))
  assert.deepEqual(minimum(once(trade.price)), minimum(trade.price))
  const rows = [{ ...trade, get id() { rows.length = 1; return id } }, trade]
  reject(() => encodeRows(rows, false))
})

test('a throwing getter or revoked input proxy cannot impersonate a worker error', () => {
  const bad = new Proxy({}, { get() { throw new BridgeError('UnknownOutcome') } })
  reject(() => minimum(bad))
  reject(() => encodePatch(id, bad, 5n, trade.price))
  reject(() => encodeRows([trade, bad], false))
  const { proxy, revoke } = Proxy.revocable([], {})
  revoke()
  reject(() => encodeRows(proxy, false))
})

test('pages bound row counts, consume exact lengths and reject hidden bytes', () => {
  const data = page(encodeRows([trade], false))
  const full = page(encodeRows(Array(8192).fill(trade), false), 1)
  assert.equal(decodePage(full, false).rows.length, 8192)
  for (const projected of [false, true]) {
    assert.deepEqual(decodePage(Buffer.alloc(5), true, projected), { more: false, rows: [] })
    for (const bad of [
      null, Buffer.alloc(4), Buffer.alloc(6), hex('0100000000'), hex('0200000000'),
      hex('00ffffffff'), hex('0001200000', '00'.repeat(8193 * 8)),
    ]) malformed(() => decodePage(bad, false, projected))
  }
  for (const bad of [data.subarray(0, -1), Buffer.concat([data, Buffer.of(0)])]) {
    malformed(() => decodePage(bad, false))
  }
  for (const flag of [0, 3, 0x81]) {
    data[data.length - 1] = flag
    malformed(() => decodePage(data, false))
  }
  const ids = Buffer.concat([hex('0102000000'), u64(id), u64(U64_MAX)])
  assert.deepEqual(decodePage(ids, true, true), { more: true, rows: [id, U64_MAX] })
  malformed(() => decodePage(ids.subarray(0, -1), false, true))
})

test('a point response must contain the requested key and exactly one complete row', () => {
  const one = encodeRows([mutable], true)
  const point = Buffer.concat([one, Buffer.alloc(12, 255)])
  assert.deepEqual(decodePoint(point, true, id).token,
    { revision: 4n, commitSeq: U64_MAX, opIndex: 0xffff_ffff })
  for (const bad of [
    null, Buffer.alloc(3), Buffer.alloc(4), one, point.subarray(0, -1),
    Buffer.concat([point, Buffer.of(0)]), encodeRows([mutable, mutable], true),
  ]) malformed(() => decodePoint(bad, true, id))
  malformed(() => decodePoint(point, true, id + 1n))
  malformed(() => decodePoint(point, false, id))
})

test('aggregate distinguishes an empty input, all-null prices and a zero sum', () => {
  const total = Buffer.alloc(25)
  assert.deepEqual(decodeTotal(total), { count: 0n, sum: null })
  total[8] = 1
  malformed(() => decodeTotal(total))
  total.writeBigUInt64LE(U64_MAX)
  assert.deepEqual(decodeTotal(total), { count: U64_MAX, sum: price(0n) })
  total[8] = 0
  assert.deepEqual(decodeTotal(total), { count: U64_MAX, sum: null })
  total.fill(255, 9)
  malformed(() => decodeTotal(total))
  total[8] = 1
  assert.deepEqual(decodeTotal(total), { count: U64_MAX, sum: price(-1n) })
  total[8] = 2
  malformed(() => decodeTotal(total))
  for (const bad of [null, Buffer.alloc(24), Buffer.alloc(26)]) malformed(() => decodeTotal(bad))
})

test('acknowledgements enforce ticket floors and exact empty responses', () => {
  assert.equal(decodeEmpty(Buffer.alloc(0)), undefined)
  assert.equal(decodeTicket(u64(0n), 0n), 0n)
  assert.equal(decodeTicket(u64(1n)), 1n)
  assert.equal(decodeTicket(u64(U64_MAX), U64_MAX), U64_MAX)
  malformed(() => decodeTicket(u64(0n)))
  malformed(() => decodeTicket(u64(id), id + 1n))
  for (const bad of [null, Buffer.alloc(7), Buffer.alloc(9)]) {
    malformed(() => decodeEmpty(bad))
    malformed(() => decodeTicket(bad))
  }
})
