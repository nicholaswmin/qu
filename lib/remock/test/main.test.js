import { test } from 'node:test'
import Remock from '../index.js'

test('A stream', async t => {
  t.beforeEach(async t => {
    t.redis = new Remock()
    t.reader = t.redis.duplicate()
    t.other = t.redis.duplicate()

    await t.redis.xgroup('CREATE', 'jobs', 'workers', 0, 'MKSTREAM')
  })

  t.afterEach(t => {
    t.other.disconnect()
    t.reader.disconnect()
    t.redis.disconnect()
  })

  await t.test('with two workers waiting', async t => {
    await t.test('when two jobs arrive', async t => {
      t.beforeEach(async t => {
        const first = t.reader.xreadgroup('GROUP', 'workers', 'alice',
          'BLOCK', 0, 'STREAMS', 'jobs', '>')
        const second = t.other.xreadgroup('GROUP', 'workers', 'bob',
          'BLOCK', 0, 'STREAMS', 'jobs', '>')

        await t.waitFor(async () =>
          t.assert.match(await t.redis.info('clients'), /blocked_clients:2/))
        const a = await t.redis.xadd('jobs', '*', 'id', 'a')
        const b = await t.redis.xadd('jobs', '*', 'id', 'b')

        t.ids = [a, b]
        t.deliveries = await Promise.all([first, second])
      })

      await t.test('delivers one job to each worker', t => {
        t.assert.deepStrictEqual(t.deliveries.map(([[, [[id]]]]) => id), t.ids)
      })
    })
  })

  await t.test('with two consumer groups', async t => {
    t.beforeEach(async t => {
      t.id = await t.redis.xadd('jobs', '*', 'id', 'maths')
      await t.redis.xgroup('CREATE', 'jobs', 'audit', 0)
    })

    await t.test('when one group edits its copy', async t => {
      t.beforeEach(async t => {
        const [[, [[, fields]]]] = await t.reader.xreadgroup(
          'GROUP', 'workers', 'alice', 'STREAMS', 'jobs', '>')
        fields[1] = 'changed'
        t.record = await t.redis.xreadgroup(
          'GROUP', 'audit', 'bob', 'STREAMS', 'jobs', '>')
      })

      await t.test('gives the other group the original entry', t => {
        t.assert.deepStrictEqual(t.record,
          [['jobs', [[t.id, ['id', 'maths']]]]])
      })
    })

    await t.test('when a pending entry is removed', async t => {
      t.beforeEach(async t => {
        await t.reader.xreadgroup('GROUP', 'workers', 'alice',
          'STREAMS', 'jobs', '>')
        await t.redis.xdelex('jobs', 'DELREF', 'IDS', 1, t.id)
        t.count = await t.reader.xack('jobs', 'workers', t.id)
        t.next = await t.redis.xreadgroup('GROUP', 'audit', 'b',
          'STREAMS', 'jobs', '>')
      })

      await t.test('leaves nothing to acknowledge', t => {
        t.assert.strictEqual(t.count, 0)
      })

      await t.test('withholds it from the other group', t => {
        t.assert.strictEqual(t.next, null)
      })
    })
  })

  await t.test('when a reader times out', async t => {
    t.beforeEach(async t => {
      t.delivery = await t.reader.xreadgroup('GROUP', 'workers', 'alice',
        'BLOCK', 10, 'STREAMS', 'jobs', '>')
      t.id = await t.redis.xadd('jobs', '*', 'id', 'new')
      t.next = await t.redis.xreadgroup('GROUP', 'workers', 'bob',
        'STREAMS', 'jobs', '>')
    })

    await t.test('returns no job', t => {
      t.assert.strictEqual(t.delivery, null)
    })

    await t.test('keeps new work available to other readers', t => {
      t.assert.deepStrictEqual(t.next, [['jobs', [[t.id, ['id', 'new']]]]])
    })
  })

  await t.test('when a waiting reader disconnects', async t => {
    t.beforeEach(async t => {
      const reading = t.reader.xreadgroup('GROUP', 'workers', 'alice',
        'BLOCK', 0, 'STREAMS', 'jobs', '>')

      await t.waitFor(async () =>
        t.assert.match(await t.redis.info('clients'), /blocked_clients:1/))
      t.reader.disconnect()
      t.failure = await reading.catch(error => error)
      t.id = await t.redis.xadd('jobs', '*', 'id', 'new')
      t.next = await t.redis.xreadgroup('GROUP', 'workers', 'bob',
        'STREAMS', 'jobs', '>')
    })

    await t.test('rejects the pending read', t => {
      t.assert.match(t.failure.message, /closed/i)
    })

    await t.test('keeps new work available to other readers', t => {
      t.assert.deepStrictEqual(t.next, [['jobs', [[t.id, ['id', 'new']]]]])
    })
  })
})
