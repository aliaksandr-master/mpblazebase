import assert from 'node:assert/strict'
import { copyFile, mkdtemp, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { basename, join } from 'node:path'
import { spawnSync } from 'node:child_process'
import { Client, version } from 'mpblaze'

const binary = process.env.MPB_BIN
const negotiated = new Set()
const id = 9007199254740993n
const timestampNs = 1700000000000000001n
const price = { coefficient: 123400n, scale: 4 }
const changed = { coefficient: 123500n, scale: 4 }
const base = { revision: 4n, commitSeq: 1n, opIndex: 0 }
const latest = { revision: 5n, commitSeq: 2n, opIndex: 0 }
const zero = { coefficient: 0n, scale: 4 }

function fixture(mutable, patched) {
  const row = (key, value, ns, revision = 4n) => ({
    id: key, price: value, timestampNs: ns, ...(mutable ? { revision } : {})
  })
  return [
    row(id, patched ? changed : price, timestampNs, patched ? 5n : 4n),
    row(id + 1n, null, -1n),
    row(id + (mutable ? 2n : 1n), zero, 0n)
  ]
}

async function node(action, profile, path) {
  const mutable = profile === 'mutable'
  const patched = action === 'patched'
  const expected = fixture(mutable, patched)
  const db = await Client.open(path, { binary, mutable, create: action === 'create' })
  try {
    assert.equal(db.capabilities.profile, profile)
    assert.equal(db.capabilities.registryVersion, 1)
    negotiated.add(db.capabilities.coreVersion)
    if (action === 'create') {
      const ticket = await db.insert(expected)
      assert.equal(ticket, 1n)
      const controller = new AbortController()
      const wait = db.barrier(ticket, { signal: controller.signal })
      controller.abort()
      await assert.rejects(wait, { name: 'AbortError' })
      assert.equal(await db.barrier(ticket), ticket)
      assert.equal(await db.sync(), ticket)
    }
    assert.deepEqual(await db.scan(), expected)
    assert.deepEqual(await db.above(zero), expected.slice(0, 1))
    assert.deepEqual(await db.idsAbove(zero), [id])
    assert.deepEqual(await db.total(), { count: 3n, sum: expected[0].price })
    const found = await db.get(id)
    assert.deepEqual(found, { row: expected[0], token: mutable ? (patched ? latest : base) : null })
    if (db.capabilities.operations.includes('multi_get')) {
      const slots = await db.multiGet([id, id + 3n, id, id + 1n])
      assert.deepEqual(slots.slice(0, 3), [found, null, found])
      if (mutable) assert.deepEqual(slots[3], await db.get(id + 1n))
      else assert.equal(slots[3].code, 'Conflict')
    } else {
      await assert.rejects(db.multiGet([id]), { code: 'Unsupported' })
    }
    if (!mutable) {
      await assert.rejects(db.patch(id, found.token, 5n, changed), { code: 'Unsupported' })
    } else if (action === 'patch') {
      assert.equal(await db.patch(id, base, 5n, changed), 2n)
      assert.equal(await db.barrier(2n), 2n)
    }
    if (patched || action === 'patch') {
      await assert.rejects(db.patch(id, base, 5n, changed), { code: 'Conflict' })
    }
  } finally {
    await db.close()
  }
}

function run(executable, args) {
  const result = spawnSync(executable, args, { encoding: 'utf8' })
  assert.ifError(result.error)
  assert.equal(result.status, 0, result.stderr + result.stdout)
  return result.stdout.trim()
}

const python = ['run', '--no-sync', 'python', '-B', '-P', '-W', 'error']
const pythonVersion = run('uv', [...python, '-c', 'import mpblaze; print(mpblaze.__version__)'])

const hosts = {
  rust: (...args) => run(process.env.MPB_FIXTURE, args),
  python(action, profile, path) {
    const output = run('uv', [...python, 'clients/python/conformance.py', action, profile, path])
    const [client, core, operation, mode] = output.split(' ')
    assert.deepEqual([client, operation, mode], ['python', action, profile])
    negotiated.add(core)
  },
  node
}

async function verify(action, profile, path) {
  const before = await readFile(path)
  for (const read of Object.values(hosts)) {
    await read(action, profile, path)
    assert.deepEqual(await readFile(path), before)
  }
  run(binary, ['check', path])
  assert.equal(negotiated.size, 1)
  console.log('verified', basename(path), action, profile, 'core', ...negotiated,
    'registry', 1, 'python', pythonVersion, 'node', version)
}

const root = await mkdtemp(join(tmpdir(), 'trade-matrix-'))
try {
  const prototype = join(root, 'prototype.mpart')
  await copyFile('clients/conformance/raw-v1.golden', prototype)
  const original = await readFile(prototype)
  await assert.rejects(Client.open(prototype, { binary }), { code: 'Unsupported' })
  assert.deepEqual(await readFile(prototype), original)
  for (const [producer, write] of Object.entries(hosts)) {
    const raw = join(root, producer + '.append')
    await write('create', 'append', raw)
    await verify('verify', 'append', raw)
    for (const [editor, edit] of Object.entries(hosts)) {
      const file = join(root, producer + '-' + editor + '.mutable')
      await write('create', 'mutable', file)
      await verify('verify', 'mutable', file)
      await edit('patch', 'mutable', file)
      await verify('patched', 'mutable', file)
    }
    console.log('Trade matrix passed', { producer, nodeClient: version, readers: Object.keys(hosts) })
  }
} finally {
  await rm(root, { recursive: true })
}
