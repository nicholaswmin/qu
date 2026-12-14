import { test } from 'node:test'

import Redis from './utils/redis/index.js'
import { Job, Queue } from '../index.js'

const redis = new Redis()

test('A queue', async t => {
  let producer, alice, bob

  t.before(async () => {
    await redis.start()
    producer = redis.connect()
    alice = await redis.connectNode({ RESP: 2 })
    bob = redis.connect()
  })

  t.after(() => redis.stop())

  t.beforeEach(async t => {
    await redis.reset()

    t.queue = new Queue(producer, Job)
    t.alice = new Queue(alice, Job)
    t.bob = new Queue(bob, Job)
  })

  await t.test('with one job waiting', async t => {
    t.beforeEach(t => t.queue.add(new Job('maths')))

    await t.test('when one worker asks for work', async t => {
      t.beforeEach(async t => {
        t.job = await t.alice.take('alice')
      })

      await t.test('delivers the job with its original ID', t => {
        t.assert.strictEqual(t.job.id, 'maths')
      })
    })

    await t.test('when two workers ask at once', async t => {
      t.beforeEach(async t => {
        const jobs = await Promise.all([
          t.alice.take('alice', 200),
          t.bob.take('bob', 200)
        ])

        t.delivered = jobs.filter(Boolean)
      })

      await t.test('delivers it to just one worker', t => {
        t.assert.deepStrictEqual(t.delivered.map(job => job.id), ['maths'])
      })
    })
  })

  await t.test('with one worker waiting', async t => {
    await t.test('when a job arrives', async t => {
      t.beforeEach(async t => {
        const delivery = t.queue.take('alice')

        await t.waitFor(async () =>
          t.assert.strictEqual(await redis.blockedClients(), 1))
        await t.queue.add(new Job('maths'))

        t.job = await delivery
      })

      await t.test('delivers it to that worker', t => {
        t.assert.strictEqual(t.job.id, 'maths')
      })
    })

    await t.test('when the wait expires', async t => {
      t.beforeEach(async t => {
        t.job = await t.alice.take('alice', 50)
      })

      await t.test('returns no job', t => {
        t.assert.strictEqual(t.job, null)
      })
    })
  })
})
