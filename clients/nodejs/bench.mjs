import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { performance } from 'node:perf_hooks'
import { setImmediate } from 'node:timers/promises'
import { Client, version } from 'mpblaze'
import { encodeRows, decodePage } from './src/codec.mjs'
import { Transport } from './src/transport.mjs'

const binary = process.env.MPB_BIN
const root = await mkdtemp(join(tmpdir(), 'trade-bench-'))
const path = join(root, 'bench.mpart')

async function medianUs(operation, count = 11) {
  await operation()
  const samples = []
  for (let i = 0; i < count; ++i) {
    await setImmediate()
    const start = performance.now()
    await operation()
    samples.push(1000 * (performance.now() - start))
  }
  return Math.round(samples.sort((a, b) => a - b)[Math.floor(count / 2)])
}

async function timedScans(db, expected) {
  const ticks = []
  let previous = performance.now()
  const timer = setInterval(() => {
    const now = performance.now()
    ticks.push(now - previous)
    previous = now
  }, 1)
  try {
    for (let i = 0; i < 20; ++i) assert.equal((await db.scan()).length, expected)
    await setImmediate()
  } finally {
    clearInterval(timer)
  }
  ticks.push(performance.now() - previous)
  return { intervals: ticks.length, maxGapUs: Math.round(Math.max(...ticks) * 1000) }
}

async function retainedPages(transport) {
  const references = []
  const held = []
  for (let n = 0; n < 8; ++n) {
    const data = await transport.call('scan')
    references.push(new WeakRef(data.buffer))
    held.push(decodePage(data, false).rows[0])
  }
  return { references, held }
}

try {
  execFileSync(process.env.MPB_FIXTURE, ['bench', 'append', path], { stdio: 'inherit' })
  const worker = await Transport.open(path, { binary })
  let rows
  try {
    const data = await worker.call('scan')
    const page = decodePage(data, false)
    assert.equal(page.more, false)
    rows = page.rows
    assert.deepEqual(encodeRows(rows, false), data.subarray(1))
    const finishUs = await medianUs(() => worker.call('finish'), 101)
    const wireUs = await medianUs(() => worker.call('scan'))
    const decodeUs = await medianUs(() => decodePage(data, false))
    const encodeUs = await medianUs(() => encodeRows(rows, false))
    const { references, held } = await retainedPages(worker)
    for (let i = 0; i < 3; i++) {
      await setImmediate()
      global.gc()
    }
    const retained = references.filter(ref => ref.deref() !== undefined).length
    assert.deepEqual(held, Array(8).fill(rows[0]))
    console.log('node codec', { version, core: worker.capabilities.coreVersion,
      rows: rows.length, finishUs, wireUs, decodeUs, encodeUs, retained, sampled: references.length })
  } finally {
    await worker.close()
  }

  const client = await Client.open(join(root, 'output.mpart'), { binary, create: true })
  try {
    const start = performance.now()
    const ticket = await client.insert(rows)
    const insertUs = Math.round((performance.now() - start) * 1000)
    assert.equal(await client.barrier(ticket), ticket)
    assert.deepEqual(await client.scan(), rows)
    const scanUs = await medianUs(() => client.scan())
    if (client.capabilities.operations.includes('multi_get')) {
      const ids = Array.from({ length: 256 }, (_, i) => BigInt(i % 128))
      const individual = async () => {
        const results = []
        for (const id of ids) results.push(await client.get(id))
        return results
      }
      assert.deepEqual(await client.multiGet(ids), await individual())
      const individualUs = await medianUs(individual, 7)
      const multiGetUs = await medianUs(() => client.multiGet(ids), 7)
      console.log('node lookups', { keys: ids.length, unique: 128, individualUs, multiGetUs })
    }
    const delay = await timedScans(client, rows.length)
    console.log('node client', { insertUs, scanUs, ...delay })
  } finally {
    await client.close()
  }
} finally {
  await rm(root, { recursive: true })
}
