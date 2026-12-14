import { test } from 'node:test'

import Redis from './utils/redis/index.js'
import Task from './utils/task/index.js'
import { Queue } from '../index.js'

const redis = new Redis()

test('A queue', async t => {
  let client, worker

  t.before(async () => {
    await redis.start()
    client = await redis.connectNode()
    worker = redis.connect()
  })

  t.after(() => redis.stop())

  t.beforeEach(async t => {
    await redis.reset()
    t.queue = new Queue(client, Task, { concurrency: 2 })
    t.worker = new Queue(worker, Task)
  })

  await t.test('with two slots and three jobs', async t => {
    t.beforeEach(async t => {
      for (const id of ['maths', 'physics', 'chemistry'])
        await t.queue.add(new Task(id))

      t.controller = new AbortController()
      t.slots = Array.from({ length: 3 }, () => Promise.withResolvers())
      t.started = []
      t.observe = job => {
        t.slots[t.started.length].resolve(job)
        t.started.push(job)
      }

      Task.events.on('start', t.observe)
    })

    t.afterEach(async t => {
      Task.events.off('start', t.observe)
      t.controller.abort()
      for (const task of t.started)
        task.result.resolve()

      await t.running
    })

    await t.test('when processing begins', async t => {
      t.beforeEach(async t => {
        t.running = t.queue.run('alice', { signal: t.controller.signal })
        await t.slots[1].promise
        t.waiting = await t.worker.take('bob', 100)
      })

      await t.test('runs exactly two jobs concurrently', t => {
        t.assert.deepStrictEqual([t.started.length, t.waiting?.id],
          [2, 'chemistry'])
      })
    })

    await t.test('when one running job returns', async t => {
      t.beforeEach(async t => {
        t.running = t.queue.run('alice', { signal: t.controller.signal })
        await t.slots[1].promise
        t.started[0].result.resolve()
        t.next = await t.slots[2].promise
      })

      await t.test('starts the waiting job', t => {
        t.assert.strictEqual(t.next.id, 'chemistry')
      })
    })

    await t.test('when one running job throws', async t => {
      t.beforeEach(async t => {
        t.running = t.queue.run('alice', { signal: t.controller.signal })
        await t.slots[1].promise
        t.started[0].result.reject(new Error('Job failed'))
        t.next = await t.slots[2].promise
      })

      await t.test('starts the waiting job', t => {
        t.assert.strictEqual(t.next.id, 'chemistry')
      })
    })
  })

  await t.test('under Redis memory pressure', async t => {
    t.beforeEach(async t => {
      await redis.config('maxmemory', 0)
      await t.queue.add(new Task('maths'))
      await redis.config('maxmemory', Math.ceil(await redis.memory() / 0.85))
    })

    t.afterEach(async t => {
      await redis.config('maxmemory', 0)
      await t.pending
    })

    await t.test('when a producer adds a job', async t => {
      t.beforeEach(async t => {
        t.accepted = t.mock.fn()
        t.pending = t.queue.add(new Task('physics')).then(t.accepted)
        await t.worker.take('alice')
        await t.worker.take('alice', 100)
      })

      await t.test('keeps the submission pending', t => {
        t.assert.strictEqual(t.accepted.mock.callCount(), 0)
      })
    })

    await t.test('when a worker asks for work', async t => {
      t.beforeEach(async t => {
        t.job = await t.worker.take('alice')
      })

      await t.test('delivers previously accepted work', t => {
        t.assert.strictEqual(t.job.id, 'maths')
      })
    })

    await t.test('when enough memory is freed', async t => {
      t.beforeEach(async t => {
        t.pending = t.queue.add(new Task('physics'))
        const first = await t.worker.take('alice')
        const early = await t.worker.take('alice', 100)

        await redis.config('maxmemory', 0)
        await t.pending
        const next = await t.worker.take('alice', 500)
        const extra = await t.worker.take('alice', 50)

        t.deliveries = [first?.id, early, next?.id, extra]
      })

      await t.test('accepts the waiting submission once', t => {
        t.assert.deepStrictEqual(t.deliveries, ['maths', null, 'physics', null])
      })
    })
  })
})
