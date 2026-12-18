import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'

const { Client, version } = await import(pathToFileURL(join(process.env.OLD_NODE, 'src/index.mjs')))
assert.equal(Client.prototype.multiGet, undefined)
const root = await mkdtemp(join(tmpdir(), 'trade-previous-'))
try {
  for (const profile of ['append', 'mutable']) {
    const path = join(root, profile)
    execFileSync(process.env.MPB_FIXTURE, ['create', profile, path])
    const added = {
      id: 9007199254740999n, price: null, timestampNs: -7n,
      ...(profile === 'mutable' ? { revision: 1n } : {})
    }
    for (const readOnly of [false, true]) {
      const client = await Client.open(path, {
        binary: process.env.MPB_BIN, mutable: profile === 'mutable', readOnly
      })
      try {
        assert(client.capabilities.operations.includes('multi_get'))
        assert.deepEqual((await client.get(9007199254740993n)).row, (await client.scan())[0])
        if (readOnly) {
          assert.deepEqual((await client.get(added.id)).row, added)
        } else {
          const ticket = await client.insert([added])
          assert.equal(await client.barrier(ticket), ticket)
        }
        console.log('prior Node', version, profile, 'readOnly', readOnly)
      } finally {
        await client.close()
      }
    }
  }
} finally {
  await rm(root, { recursive: true })
}
