import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Client, version } from 'mpblaze'

const root = await mkdtemp(join(tmpdir(), 'trade-example-'))
try {
  const options = { binary: process.env.MPB_BIN, mutable: true }
  const file = join(root, 'trades.mpart')
  const id = 9007199254740993n
  const price = { coefficient: 123400n, scale: 4 }
  const timestampNs = 1700000000000000001n
  const writer = await Client.open(file, { ...options, create: true })
  try {
    console.log({ version, ...writer.capabilities })
    await writer.insert([{ id, price, timestampNs, revision: 4n }])
    const { token } = await writer.get(id)
    const ticket = await writer.patch(id, token, 5n, { coefficient: 123500n, scale: 4 })
    assert.equal(await writer.barrier(ticket), ticket)
  } finally {
    await writer.close()
  }

  const reader = await Client.open(file, { ...options, readOnly: true })
  try {
    assert.deepEqual(await reader.idsAbove(price), [id])
    for await (const batch of reader.batches()) console.log(batch)
  } finally {
    await reader.close()
  }
} finally {
  await rm(root, { recursive: true })
}
