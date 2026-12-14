import { once } from 'node:events'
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

  await t.test('with two jobs waiting', async t => {
    t.beforeEach(t => t.queue.add(new Task('physics')))

    await t.test('when one is ejected', async t => {
      t.beforeEach(async t => {
        await t.queue.eject('maths')
        t.other = await t.queue.take('alice')
        t.extra = await t.queue.take('alice', 50)
        t.replacement = await t.queue.add(new Task('maths'))
        t.received = await t.queue.take('alice', 200)
      })

      await t.test('delivers only the other job', t => {
        t.assert.deepStrictEqual([t.other.id, t.extra], ['physics', null])
      })

      await t.test('accepts new work for the ejected ID', t => {
        t.assert.notStrictEqual(t.replacement, t.original)
        t.assert.strictEqual(t.received.entryId, t.replacement)
      })
    })

    await t.test('when an unknown ID is ejected', async t => {
      t.beforeEach(async t => {
        await t.queue.eject('chemistry')
        t.jobs = [await t.queue.take('alice'), await t.queue.take('alice')]
      })

      await t.test('delivers both jobs', t => {
        t.assert.deepStrictEqual(t.jobs.map(job => job.id).sort(),
          ['maths', 'physics'])
      })
    })
  })

  await t.test('with a job running', async t => {
    await t.test('when it is ejected', async t => {
      t.beforeEach(async t => {
        const job = await t.queue.take('alice')
        const started = once(Task.events, 'start')
        const done = t.queue.process(job)

        await started
        await t.queue.eject('maths')
        t.replacement = await t.queue.add(new Task('maths'))
        t.received = await t.queue.take('bob', 200)

        job.result.resolve('finished')
        t.result = await done
      })

      await t.test('lets the current run finish', t => {
        t.assert.strictEqual(t.result, 'finished')
      })

      await t.test('accepts a replacement immediately', t => {
        t.assert.notStrictEqual(t.replacement, t.original)
        t.assert.strictEqual(t.received.entryId, t.replacement)
      })
    })
  })

  await t.test('with an abandoned job', async t => {
    await t.test('when it is ejected', async t => {
      t.beforeEach(async t => {
        const connection = redis.connect()
        const worker = new Queue(connection, Task)

        await worker.take('alice')
        connection.disconnect()
        await t.queue.eject('maths')
        await t.queue.add(new Task('maths'))
        t.job = await t.queue.take('bob')
      })

      await t.test('accepts a replacement immediately', t => {
        t.assert.notStrictEqual(t.job.entryId, t.original)
      })
    })
  })

  await t.test('with a replacement waiting under an ejected ID', async t => {
    t.beforeEach(async t => {
      t.job = await t.queue.take('alice')
      const started = once(Task.events, 'start')
      t.done = t.queue.process(t.job)

      await started
      await t.queue.eject('maths')
      t.replacement = await t.queue.add(new Task('maths'))
    })

    t.afterEach(async t => {
      t.job.result.resolve()
      await t.done.catch(error => {
        if (error !== t.cause)
          throw error
      })
    })

    await t.test('when the old run returns', async t => {
      t.beforeEach(async t => {
        t.job.result.resolve()
        await t.done
        await t.queue.add(new Task('maths'))
        t.jobs = [await t.queue.take('bob'), await t.queue.take('bob', 50)]
      })

      await t.test('delivers only the replacement', t => {
        t.assert.deepStrictEqual(t.jobs.map(job => job?.entryId),
          [t.replacement, undefined])
      })
    })

    await t.test('when the old run throws', async t => {
      t.beforeEach(async t => {
        t.cause = new Error('Old run failed')
        t.job.result.reject(t.cause)
        await t.assert.rejects(t.done, t.cause)

        await t.queue.add(new Task('maths'))
        t.jobs = [await t.queue.take('bob'), await t.queue.take('bob', 50)]
      })

      await t.test('delivers only the replacement', t => {
        t.assert.deepStrictEqual(t.jobs.map(job => job?.entryId),
          [t.replacement, undefined])
      })
    })
  })
})
