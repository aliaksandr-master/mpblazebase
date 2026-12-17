import { Buffer } from 'node:buffer'

const INSERT_LIMIT = 200_000
const PAGE_LIMIT = 8_192
const SCALE = 4
const DECIMAL_LIMIT = 10n ** 38n

export class BridgeError extends Error {
  constructor(code) {
    super(code)
    this.name = 'BridgeError'
    this.code = code
  }
}

function input(valid) {
  if (!valid) throw new BridgeError('InvalidSchema')
}

// Accessors and proxies can throw arbitrary values before a request is sent.
function encoder(build) {
  return (...args) => {
    try {
      return build(...args)
    } catch {
      throw new BridgeError('InvalidSchema')
    }
  }
}

function response(valid) {
  if (!valid) throw new BridgeError('UnknownOutcome')
}

function record(value) {
  input(typeof value === 'object' && value !== null && !Array.isArray(value))
  return value
}

function unsigned(value) {
  input(typeof value === 'bigint' && BigInt.asUintN(64, value) === value)
  return value
}

export function u64(value) {
  const data = Buffer.alloc(8)
  data.writeBigUInt64LE(unsigned(value))
  return data
}

function coefficient(price) {
  const { scale, coefficient: raw } = record(price)
  input(scale === SCALE && typeof raw === 'bigint' && BigInt.asIntN(128, raw) === raw)
  return raw
}

function writeDecimal(data, offset, raw) {
  data.writeBigUInt64LE(BigInt.asUintN(64, raw), offset)
  data.writeBigInt64LE(raw >> 64n, offset + 8)
}

export const minimum = encoder(price => {
  const raw = coefficient(price)
  input(raw > -DECIMAL_LIMIT && raw < DECIMAL_LIMIT)
  const data = Buffer.alloc(16)
  writeDecimal(data, 0, raw)
  return data
})

export const encodePatch = encoder((id, base, revision, price) => {
  const { revision: previous, commitSeq, opIndex } = record(base)
  input(Number.isInteger(opIndex) && opIndex >= 0 && opIndex <= 0xffff_ffff)
  const data = Buffer.alloc(52)
  data.writeBigUInt64LE(unsigned(id), 0)
  data.writeBigUInt64LE(unsigned(previous), 8)
  data.writeBigUInt64LE(unsigned(commitSeq), 16)
  data.writeUInt32LE(opIndex, 24)
  data.writeBigUInt64LE(unsigned(revision), 28)
  writeDecimal(data, 36, coefficient(price))
  return data
})

// Offsets include the row count, but exclude the page flag and point token.
function layout(count, mutable) {
  const prices = 4 + count * 8
  const times = prices + count * 16
  const revisions = times + count * 8
  const bitmap = revisions + (mutable ? count * 8 : 0)
  return { prices, times, revisions, bitmap, size: bitmap + Math.ceil(count / 8) }
}

export const encodeRows = encoder((rows, mutable) => {
  input(Array.isArray(rows))
  const count = rows.length
  input(Number.isInteger(count) && count > 0 && count <= INSERT_LIMIT)
  const { prices, times, revisions, bitmap, size } = layout(count, mutable)
  const data = Buffer.alloc(size)
  data.writeUInt32LE(count)
  for (let i = 0; i < count; i++) {
    const { id, price, timestampNs, revision } = record(rows[i])
    data.writeBigUInt64LE(unsigned(id), 4 + i * 8)
    if (price !== null) {
      writeDecimal(data, prices + i * 16, coefficient(price))
      data[bitmap + (i >> 3)] |= 1 << (i & 7)
    }
    input(typeof timestampNs === 'bigint' && BigInt.asIntN(64, timestampNs) === timestampNs)
    data.writeBigInt64LE(timestampNs, times + i * 8)
    if (mutable) data.writeBigUInt64LE(unsigned(revision), revisions + i * 8)
    else input(revision === undefined)
  }
  return data
})

function readPrice(data, offset, present) {
  const raw = data.readBigUInt64LE(offset) | (data.readBigInt64LE(offset + 8) << 64n)
  if (present === 1) return { coefficient: raw, scale: SCALE }
  response(present === 0 && raw === 0n)
  return null
}

function decodeRows(data, count, mutable) {
  const { prices, times, revisions, bitmap, size } = layout(count, mutable)
  response(data.length === size)
  if (count % 8) response((data[size - 1] >> (count % 8)) === 0)
  const rows = new Array(count)
  for (let i = 0; i < count; i++) {
    const present = (data[bitmap + (i >> 3)] >> (i & 7)) & 1
    const row = {
      id: data.readBigUInt64LE(4 + i * 8),
      price: readPrice(data, prices + i * 16, present),
      timestampNs: data.readBigInt64LE(times + i * 8),
    }
    if (mutable) row.revision = data.readBigUInt64LE(revisions + i * 8)
    rows[i] = row
  }
  return rows
}

export function decodePage(data, mutable, projected = false) {
  response(Buffer.isBuffer(data) && data.length >= 5 && data[0] <= 1)
  const more = data[0] === 1
  const count = data.readUInt32LE(1)
  response(count <= PAGE_LIMIT && (!more || count > 0))
  if (!projected) return { more, rows: decodeRows(data.subarray(1), count, mutable) }
  response(data.length === 5 + count * 8)
  const rows = new Array(count)
  for (let i = 0; i < count; i++) rows[i] = data.readBigUInt64LE(5 + i * 8)
  return { more, rows }
}

export function decodePoint(data, mutable, id) {
  response(Buffer.isBuffer(data))
  if (data.length === 0) return null
  response(data.length >= 4 && data.readUInt32LE() === 1)
  const [row] = decodeRows(mutable ? data.subarray(0, -12) : data, 1, mutable)
  response(row.id === id)
  const token = mutable ? {
    revision: row.revision,
    commitSeq: data.readBigUInt64LE(data.length - 12),
    opIndex: data.readUInt32LE(data.length - 4),
  } : null
  return { row, token }
}

export function decodeTotal(data) {
  response(Buffer.isBuffer(data) && data.length === 25)
  const count = data.readBigUInt64LE()
  const sum = readPrice(data, 9, data[8])
  response(count > 0n || sum === null)
  return { count, sum }
}

export function decodeTicket(data, minimum = 1n) {
  response(Buffer.isBuffer(data) && data.length === 8)
  const ticket = data.readBigUInt64LE()
  response(ticket >= minimum)
  return ticket
}

export function decodeEmpty(data) {
  response(Buffer.isBuffer(data) && data.length === 0)
}
