import { test } from 'node:test'

import Redis from './utils/redis/index.js'
import Task from './utils/task/index.js'
import { Queue } from '../index.js'

const redis = new Redis()

test('A queue', async t => {
  let producer, worker

  t.before(async () => {
    await redis.start()
    producer = redis.connect()
    worker = redis.connect()
  })

  t.after(() => redis.stop())

  t.beforeEach(async t => {
    await redis.reset()
    t.queue = new Queue(producer, Task)
    t.worker = new Queue(worker, Task)
  })

  await t.test('when Redis rejects a submission', async t => {
    t.beforeEach(async t => {
      await redis.config('min-replicas-to-write', 1)
      try {
        t.failure = await t.queue.add(new Task('maths')).catch(error => error)
      } finally {
        await redis.config('min-replicas-to-write', 0)
      }
      await t.queue.add(new Task('maths'))
      t.received = await t.worker.take('alice', 200)
    })

    await t.test('reports the rejection to the producer', t => {
      t.assert.match(t.failure.message, /NOREPLICAS/)
    })

    await t.test('leaves the ID available for resubmission', t => {
      t.assert.strictEqual(t.received.id, 'maths')
    })
  })

  await t.test('with a submission awaiting confirmation', async t => {
    t.beforeEach(async t => {
      const delivery = t.worker.take('alice')

      await t.waitFor(async () =>
        t.assert.strictEqual(await redis.blockedClients(), 1))

      await redis.pause(2000, 'WRITE')
      const accepted = t.mock.fn()
      const pending = t.queue.add(new Task('maths')).then(accepted)

      try {
        await t.waitFor(async () =>
          t.assert.strictEqual(await redis.blockedClients(), 2))
        t.confirmations = accepted.mock.callCount()
      } finally {
        await redis.resume()
      }

      await pending
      t.job = await delivery
    })

    await t.test('while Redis is paused', async t => {
      await t.test('keeps the submission pending', t => {
        t.assert.strictEqual(t.confirmations, 0)
      })
    })

    await t.test('when Redis responds again', async t => {
      await t.test('delivers the job to the waiting worker', t => {
        t.assert.strictEqual(t.job.id, 'maths')
      })
    })
  })

  await t.test('after Redis restarts with its data intact', async t => {
    t.beforeEach(async t => {
      await t.queue.add(new Task('maths'))
      const job = await t.worker.take('alice')

      job.result.resolve()
      await t.worker.process(job)
      t.original = await t.queue.add(new Task('physics'))

      await redis.crash()
      await redis.restart()
      t.duplicate = await t.queue.add(new Task('physics'))
      t.next = await t.worker.take('alice')
      t.extra = await t.worker.take('alice', 50)
    })

    await t.test('delivers waiting jobs', t => {
      t.assert.strictEqual(t.next.entryId, t.original)
    })

    await t.test('keeps outstanding IDs reserved', t => {
      t.assert.strictEqual(t.duplicate, t.original)
    })

    await t.test('does not replay completed jobs', t => {
      t.assert.deepStrictEqual([t.next.id, t.extra], ['physics', null])
    })
  })
})
