import { test } from 'node:test'

import Redis from './utils/redis/index.js'
import Task from './utils/task/index.js'
import { Queue } from '../index.js'

const redis = new Redis()

test('A queue', async t => {
  let client

  t.before(async () => {
    await redis.start()
    client = redis.connect()
  })

  t.after(() => redis.stop())

  t.beforeEach(async t => {
    await redis.reset()
    t.queue = new Queue(client, Task)
    t.original = await t.queue.add(new Task('maths'))
  })

  await t.test('when a job returns normally', async t => {
    t.beforeEach(async t => {
      const job = await t.queue.take('alice')

      job.result.resolve()
      await t.queue.process(job)
      t.next = await t.queue.take('bob', 50)
      t.replacement = await t.queue.add(new Task('maths'))
      t.received = await t.queue.take('bob', 200)
    })

    await t.test('delivers no further copies of that job', t => {
      t.assert.strictEqual(t.next, null)
    })

    await t.test('accepts new work for the same ID', t => {
      t.assert.notStrictEqual(t.replacement, t.original)
      t.assert.strictEqual(t.received.entryId, t.replacement)
    })
  })

  await t.test('when a job throws', async t => {
    t.beforeEach(async t => {
      const job = await t.queue.take('alice')
      const done = t.queue.process(job)

      t.cause = new Error('Job failed')
      job.result.reject(t.cause)
      t.failure = await done.catch(error => error)
      t.next = await t.queue.take('bob', 50)
      t.replacement = await t.queue.add(new Task('maths'))
      t.received = await t.queue.take('bob', 200)
    })

    await t.test('reports the original error', t => {
      t.assert.strictEqual(t.failure, t.cause)
    })

    await t.test('schedules no automatic retry', t => {
      t.assert.strictEqual(t.next, null)
    })

    await t.test('accepts new work for the same ID', t => {
      t.assert.notStrictEqual(t.replacement, t.original)
      t.assert.strictEqual(t.received.entryId, t.replacement)
    })
  })

  await t.test('when a worker dies before acknowledging a job', async t => {
    t.beforeEach(async t => {
      const connection = redis.connect()
      const worker = new Queue(connection, Task)

      await worker.take('alice')
      connection.disconnect()

      await t.queue.add(new Task('physics'))
      t.next = await t.queue.take('bob')
      t.extra = await t.queue.take('bob', 50)
      t.duplicate = await t.queue.add(new Task('maths'))
    })

    await t.test('does not pass the job to another worker', t => {
      t.assert.deepStrictEqual([t.next.id, t.extra], ['physics', null])
    })

    await t.test('keeps the ID reserved until ejection', t => {
      t.assert.strictEqual(t.duplicate, t.original)
    })
  })
})
