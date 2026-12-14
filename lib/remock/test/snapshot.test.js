import { test } from 'node:test'
import Remock from '../index.js'

test('A snapshot', async t => {
  t.beforeEach(async t => {
    t.source = new Remock()
    await t.source.xgroup('CREATE', 'jobs', 'workers', 0, 'MKSTREAM')
  })

  t.afterEach(t => t.source.disconnect())

  await t.test('with one pending job and one waiting', async t => {
    t.beforeEach(async t => {
      t.first = await t.source.xadd('jobs', '*', 'job', 'first')
      await t.source.hset('ids', 'a', t.first)
      await t.source.xreadgroup('GROUP', 'workers', 'alice',
        'STREAMS', 'jobs', '>')
      t.second = await t.source.xadd('jobs', '*', 'job', 'second')
    })

    await t.test('when restored', async t => {
      t.beforeEach(async t => {
        const snapshot = JSON.stringify(t.source)

        await t.source.flushdb()
        t.redis = Remock.from(snapshot)
      })

      await t.test('delivers only the waiting job', async t => {
        const jobs = await t.redis.xreadgroup('GROUP', 'workers', 'bob',
          'STREAMS', 'jobs', '>')

        t.assert.deepStrictEqual(jobs,
          [['jobs', [[t.second, ['job', 'second']]]]])
      })

      await t.test('accepts acknowledgement of the pending job', async t => {
        t.assert.strictEqual(await t.redis.xack('jobs', 'workers', t.first), 1)
      })

      await t.test('preserves the hash fields', async t => {
        t.assert.strictEqual(await t.redis.hget('ids', 'a'), t.first)
      })
    })
  })

  await t.test('with its last entry removed', async t => {
    t.beforeEach(async t => {
      t.old = await t.source.xadd('jobs', '*', 'id', 'a')
      await t.source.xdelex('jobs', 'DELREF', 'IDS', 1, t.old)
    })

    await t.test('when a job arrives after restoration', async t => {
      t.beforeEach(async t => {
        const redis = Remock.from(JSON.stringify(t.source))

        t.next = await redis.xadd('jobs', '*', 'id', 'b')
      })

      await t.test('assigns a fresh entry ID', t => {
        t.assert.notStrictEqual(t.next, t.old)
      })
    })
  })

  await t.test('taken during a blocked read', async t => {
    t.beforeEach(async t => {
      const read = t.source.xreadgroup('GROUP', 'workers', 'alice',
        'BLOCK', 0, 'STREAMS', 'jobs', '>')

      const redis = Remock.from(JSON.stringify(t.source))
      await t.source.duplicate().xadd('jobs', '*', 'id', 'original')
      await read
      t.clients = await redis.info('clients')
    })

    await t.test('restores without blocked clients', t => {
      t.assert.match(t.clients, /blocked_clients:0/)
    })
  })
})
